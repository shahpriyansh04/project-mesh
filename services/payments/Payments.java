import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Sample service "payments": pretends to charge cards.
 *
 * <p>It is deliberately naive: two executions of the same request are two charges, visible in
 * {@code GET /?key=}. Preventing the second execution is the job of the mesh. The exception is a
 * key for which {@code GET /status} once answered "not_done", see {@link Ledger}.
 */
public final class Payments {
    private static final int MAX_BODY = 64 * 1024;
    private static final int MAX_LISTED = 100;
    private static final int CRASH_EXIT_CODE = 137;

    private final Ledger ledger;
    private final boolean faults;

    private Payments(Ledger ledger, boolean faults) {
        this.ledger = ledger;
        this.faults = faults;
    }

    public static void main(String[] args) throws IOException {
        // Without this, Nagle's algorithm can delay replies on reused connections by 40 ms.
        System.setProperty("sun.net.httpserver.nodelay", "true");
        Map<String, String> env = System.getenv();
        String ledgerPath = env.getOrDefault("LEDGER_PATH", "");
        Ledger ledger = new Ledger(ledgerPath.isEmpty() ? null : Path.of(ledgerPath));
        Payments service = new Payments(ledger, "1".equals(env.get("ENABLE_TEST_FAULTS")));

        InetSocketAddress address = new InetSocketAddress(
                env.getOrDefault("HOST", "0.0.0.0"), Integer.parseInt(env.getOrDefault("PORT", "9003")));
        HttpServer server = HttpServer.create(address, 128);
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);
        server.createContext("/", service::handle);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(10); // returns early once running requests are done
            executor.shutdown();
            log("stopped");
        }));
        server.start();
        log("listening", "port", server.getAddress().getPort(), "shared_ledger", ledger.isShared(),
                "test_faults", service.faults);
    }

    private void handle(HttpExchange exchange) throws IOException {
        long start = System.nanoTime();
        String path = exchange.getRequestURI().getPath();
        Reply reply;
        try {
            reply = route(exchange, path);
        } catch (RequestException e) {
            reply = new Reply(e.status, Json.object("error", e.getMessage()));
        } catch (IOException | RuntimeException e) {
            log("request failed", "error", e.toString());
            reply = new Reply(500, Json.object("error", "internal error"));
        }
        byte[] body = reply.body.getBytes(StandardCharsets.UTF_8);
        try (exchange) {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            if (exchange.getRequestMethod().equals("HEAD")) {
                exchange.sendResponseHeaders(reply.status, -1);
            } else {
                exchange.sendResponseHeaders(reply.status, body.length);
                exchange.getResponseBody().write(body);
            }
        } finally {
            if (!path.equals("/health")) {
                log("request", "method", exchange.getRequestMethod(), "path", path, "status", reply.status,
                        "ms", (System.nanoTime() - start) / 100_000 / 10.0);
            }
        }
    }

    private Reply route(HttpExchange exchange, String path) throws IOException {
        String method = exchange.getRequestMethod();
        if (path.equals("/") && method.equals("POST")) {
            return charge(exchange);
        }
        if (!method.equals("GET") && !method.equals("HEAD")) {
            throw new RequestException(404, "not found");
        }
        String key = queryParameter(exchange, "key");
        switch (path) {
            case "/health":
                return new Reply(200, Json.object("status", "ok"));
            case "/":
                return new Reply(200, ledger.list(key));
            case "/status":
                if (key == null || key.isEmpty()) {
                    throw new RequestException(400, "the key parameter is required");
                }
                return new Reply(200, ledger.verdict(key));
            default:
                Payment payment = ledger.find(path.substring(1));
                if (payment == null) {
                    throw new RequestException(404, "not found");
                }
                return new Reply(200, payment.toJson());
        }
    }

    private Reply charge(HttpExchange exchange) throws IOException {
        byte[] raw = exchange.getRequestBody().readNBytes(MAX_BODY + 1);
        if (raw.length > MAX_BODY) {
            throw new RequestException(413, "body is too large");
        }
        Map<String, Object> body = Json.parseFlatObject(new String(raw, StandardCharsets.UTF_8));
        if (!(body.get("amount") instanceof Long amount) || amount < 1) {
            throw new RequestException(400, "amount must be a positive integer (cents)");
        }
        String orderId = body.get("order_id") instanceof String s ? s : "";
        String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
        Fault fault = faults ? Fault.of(exchange, body) : Fault.NONE;

        Attempt attempt = ledger.start(key == null ? "" : key);
        fault.trigger("before-charge");
        Payment payment = ledger.charge(attempt, orderId, amount);
        if (payment == null) {
            throw new RequestException(409, "this attempt was cancelled by a status check");
        }
        fault.trigger("after-charge");
        return new Reply(201, payment.toJson());
    }

    private static String queryParameter(HttpExchange exchange, String name) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query == null) {
            return null;
        }
        for (String pair : query.split("&")) {
            String[] parts = pair.split("=", 2);
            if (parts[0].equals(name)) {
                try {
                    return parts.length == 1 ? "" : URLDecoder.decode(parts[1], StandardCharsets.UTF_8);
                } catch (IllegalArgumentException e) {
                    throw new RequestException(400, "malformed query");
                }
            }
        }
        return null;
    }

    private static void log(String message, Object... fields) {
        Object[] all = new Object[fields.length + 4];
        all[0] = "service";
        all[1] = "payments";
        all[2] = "msg";
        all[3] = message;
        System.arraycopy(fields, 0, all, 4, fields.length);
        System.err.println(Json.object(all));
    }

    private record Reply(int status, String body) {}

    private record Payment(String id, String orderId, long amount, String createdAt) {
        String toJson() {
            return Json.object("id", id, "order_id", orderId, "amount", amount, "status", "charged",
                    "created_at", createdAt);
        }
    }

    /** A running request, and how many fences its key had when it started. */
    private record Attempt(String key, int fences) {}

    private static final class RequestException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final int status;

        RequestException(int status, String message) {
            super(message);
            this.status = status;
        }
    }

    /**
     * Test-only misbehavior, named by the X-Test-Fault header or the "fault" body field. The header
     * is the better choice with a key: the mesh compares bodies, so a repeat must send the same one
     * and would hit the fault again.
     */
    private record Fault(String name, long delayMs) {
        private static final Fault NONE = new Fault("", 0);
        private static final List<String> NAMES = List.of(
                "", "crash-before-charge", "crash-after-charge", "slow-before-charge", "slow-after-charge");

        static Fault of(HttpExchange exchange, Map<String, Object> body) {
            String name = exchange.getRequestHeaders().getFirst("X-Test-Fault");
            if (name == null) {
                name = body.get("fault") instanceof String s ? s : "";
            }
            if (!NAMES.contains(name)) {
                throw new RequestException(400, "unknown fault, use one of " + NAMES.subList(1, NAMES.size()));
            }
            String header = exchange.getRequestHeaders().getFirst("X-Test-Delay-Ms");
            try {
                long delay = header != null ? Long.parseLong(header)
                        : body.get("delay_ms") instanceof Long l ? l : 5000;
                return new Fault(name, Math.max(0, delay));
            } catch (NumberFormatException e) {
                throw new RequestException(400, "X-Test-Delay-Ms must be an integer");
            }
        }

        void trigger(String point) {
            if (name.equals("crash-" + point)) {
                log("test fault: crash", "point", point);
                Runtime.getRuntime().halt(CRASH_EXIT_CODE); // no shutdown hooks, like a real crash
            }
            if (name.equals("slow-" + point)) {
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /**
     * The record of attempts and charges. With a path it is an append-only file that all copies of
     * the service share; every operation holds an exclusive file lock and first reads what other
     * copies appended. Appending the CHARGED line is the charge, so it is atomic.
     *
     * <p><b>When "not_done" is true.</b> The mesh lets a client run the request again after this
     * answer, so an earlier attempt must not add a charge later. Looking for a charge is not enough:
     * the earlier attempt may be slow, or still wait in the network of a paused machine. The answer
     * is therefore given only together with a FENCED line in the same locked step, and a charge
     * obeys two rules:
     *
     * <ol>
     *   <li>An attempt that started before a fence of its key is refused.
     *   <li>Once a key was fenced, it is charged at most once. This covers an attempt that arrives
     *       after the fence: whichever of it and the retry comes second receives the existing
     *       charge.
     * </ol>
     *
     * <p>As a consequence, asking for the status of a payment that is still running cancels it.
     *
     * <p>Without a shared file another copy may have made the charge, so the answer is "unsure". The
     * file is not forced to disk: it survives a crash of the service, not of the machine.
     */
    private static final class Ledger {
        private static final String STARTED = "STARTED";
        private static final String CHARGED = "CHARGED";
        private static final String FENCED = "FENCED";

        private static final class KeyState {
            private final List<Payment> payments = new ArrayList<>();
            private int attempts;
            private int fences;
        }

        private interface Step<T> {
            T run() throws IOException;
        }

        private final FileChannel file; // null when the ledger is private to this process
        private long position; // everything before it is reflected in the maps
        private final Map<String, KeyState> keys = new HashMap<>();
        private final Map<String, Payment> payments = new LinkedHashMap<>();
        private int attempts;

        Ledger(Path path) throws IOException {
            file = path == null ? null : FileChannel.open(path,
                    StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        }

        boolean isShared() {
            return file != null;
        }

        /** Records an attempt. The key is empty for a request without one. */
        Attempt start(String key) throws IOException {
            return locked(() -> {
                append(STARTED, key);
                return new Attempt(key, keys.get(key).fences);
            });
        }

        /** Charges, or returns null if a fence cancelled the attempt. */
        Payment charge(Attempt attempt, String orderId, long amount) throws IOException {
            return locked(() -> {
                KeyState state = keys.get(attempt.key);
                if (state.fences > 0 && !state.payments.isEmpty()) {
                    return state.payments.getFirst();
                }
                if (attempt.fences < state.fences) {
                    return null;
                }
                String id = "p-" + UUID.randomUUID();
                append(CHARGED, attempt.key, id, orderId, Long.toString(amount), Instant.now().toString());
                return payments.get(id);
            });
        }

        /** Answers the check hook, see the class comment. */
        String verdict(String key) throws IOException {
            return locked(() -> {
                KeyState state = keys.get(key);
                if (state != null && !state.payments.isEmpty()) {
                    return "{\"outcome\":\"completed\",\"response\":{\"status_code\":201,"
                            + "\"content_type\":\"application/json\",\"body\":"
                            + state.payments.getFirst().toJson() + "}}";
                }
                if (!isShared()) {
                    return Json.object("outcome", "unsure");
                }
                append(FENCED, key);
                return Json.object("outcome", "not_done");
            });
        }

        Payment find(String id) throws IOException {
            return locked(() -> payments.get(id));
        }

        /** Lists the latest charges, of one key unless it is null, with the full counts. */
        String list(String key) throws IOException {
            return locked(() -> {
                KeyState state = keys.getOrDefault(key, new KeyState());
                List<Payment> all = key == null ? new ArrayList<>(payments.values()) : state.payments;
                List<String> shown = all.subList(Math.max(0, all.size() - MAX_LISTED), all.size()).stream()
                        .map(Payment::toJson).toList();
                return "{\"total\":" + all.size() + ",\"attempts\":" + (key == null ? attempts : state.attempts)
                        + ",\"payments\":[" + String.join(",", shown) + "]}";
            });
        }

        private synchronized <T> T locked(Step<T> step) throws IOException {
            if (file == null) {
                return step.run();
            }
            FileLock lock = file.lock();
            try {
                readNew();
                return step.run();
            } finally {
                lock.release();
            }
        }

        /** Applies the lines that other copies appended. */
        private void readNew() throws IOException {
            long size = file.size();
            if (size == position) {
                return;
            }
            ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(size - position));
            while (buffer.hasRemaining() && file.read(buffer, position + buffer.position()) >= 0) {
                // One call may read less than asked for.
            }
            byte[] bytes = buffer.array();
            int start = 0;
            for (int i = 0; i < buffer.position(); i++) {
                if (bytes[i] == '\n') {
                    apply(new String(bytes, start, i - start, StandardCharsets.UTF_8));
                    start = i + 1;
                }
            }
            position += start;
            if (position < size) {
                file.truncate(position); // a copy crashed while writing this line
            }
        }

        private void append(String... fields) throws IOException {
            List<String> escaped = new ArrayList<>();
            for (String field : fields) {
                escaped.add(URLEncoder.encode(field, StandardCharsets.UTF_8));
            }
            String line = String.join("\t", escaped);
            if (file != null) {
                ByteBuffer bytes = StandardCharsets.UTF_8.encode(line + "\n");
                long end = position + bytes.remaining();
                while (bytes.hasRemaining()) {
                    file.write(bytes, end - bytes.remaining());
                }
                position = end;
            }
            apply(line);
        }

        private void apply(String line) {
            String[] f = line.split("\t", -1);
            for (int i = 0; i < f.length; i++) {
                f[i] = URLDecoder.decode(f[i], StandardCharsets.UTF_8);
            }
            KeyState state = keys.computeIfAbsent(f[1], k -> new KeyState());
            switch (f[0]) {
                case STARTED -> {
                    attempts++;
                    state.attempts++;
                }
                case CHARGED -> {
                    Payment payment = new Payment(f[2], f[3], Long.parseLong(f[4]), f[5]);
                    state.payments.add(payment);
                    payments.put(payment.id, payment);
                }
                case FENCED -> state.fences++;
                default -> throw new IllegalStateException("unknown ledger entry " + f[0]);
            }
        }
    }

    /** The little JSON this service needs; the JDK has none. */
    private static final class Json {
        private final String text;
        private int at;

        private Json(String text) {
            this.text = text;
        }

        /** Builds an object from alternating names and values. */
        static String object(Object... fields) {
            StringBuilder out = new StringBuilder("{");
            for (int i = 0; i < fields.length; i += 2) {
                Object value = fields[i + 1];
                out.append(i == 0 ? "" : ",").append(quote(fields[i].toString())).append(':')
                        .append(value instanceof Number || value instanceof Boolean ? value.toString()
                                : quote(value.toString()));
            }
            return out.append('}').toString();
        }

        private static String quote(String s) {
            StringBuilder out = new StringBuilder("\"");
            for (char c : s.toCharArray()) {
                if (c == '"' || c == '\\') {
                    out.append('\\').append(c);
                } else if (c < ' ') {
                    out.append(String.format("\\u%04x", (int) c));
                } else {
                    out.append(c);
                }
            }
            return out.append('"').toString();
        }

        /** Parses an object whose values are strings, numbers, booleans or null. */
        static Map<String, Object> parseFlatObject(String text) {
            Json in = new Json(text);
            Map<String, Object> out = new HashMap<>();
            in.expect('{');
            if (!in.accept('}')) {
                do {
                    in.skipSpace();
                    String name = in.string();
                    in.expect(':');
                    out.put(name, in.scalar());
                } while (in.accept(','));
                in.expect('}');
            }
            in.skipSpace();
            if (in.at != text.length()) {
                throw malformed();
            }
            return out;
        }

        private static RequestException malformed() {
            return new RequestException(400, "body must be a flat JSON object");
        }

        private void skipSpace() {
            while (at < text.length() && " \t\r\n".indexOf(text.charAt(at)) >= 0) {
                at++;
            }
        }

        private boolean accept(char c) {
            skipSpace();
            if (at < text.length() && text.charAt(at) == c) {
                at++;
                return true;
            }
            return false;
        }

        private void expect(char c) {
            if (!accept(c)) {
                throw malformed();
            }
        }

        private char next() {
            if (at >= text.length()) {
                throw malformed();
            }
            return text.charAt(at++);
        }

        private String string() {
            if (next() != '"') {
                throw malformed();
            }
            StringBuilder out = new StringBuilder();
            for (char c = next(); c != '"'; c = next()) {
                out.append(c == '\\' ? escape() : c);
            }
            return out.toString();
        }

        private char escape() {
            char c = next();
            return switch (c) {
                case '"', '\\', '/' -> c;
                case 'n' -> '\n';
                case 't' -> '\t';
                case 'r' -> '\r';
                case 'b' -> '\b';
                case 'f' -> '\f';
                case 'u' -> {
                    String hex = "" + next() + next() + next() + next();
                    if (!hex.matches("[0-9a-fA-F]{4}")) {
                        throw malformed();
                    }
                    yield (char) Integer.parseInt(hex, 16);
                }
                default -> throw malformed();
            };
        }

        private Object scalar() {
            skipSpace();
            if (at < text.length() && text.charAt(at) == '"') {
                return string();
            }
            int start = at;
            while (at < text.length() && ",} \t\r\n".indexOf(text.charAt(at)) < 0) {
                at++;
            }
            String word = text.substring(start, at);
            switch (word) {
                case "true":
                    return true;
                case "false":
                    return false;
                case "null":
                    return null;
                default:
                    if (!word.matches("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][-+]?[0-9]+)?")) {
                        throw malformed();
                    }
                    try {
                        return Long.valueOf(word);
                    } catch (NumberFormatException e) {
                        return Double.valueOf(word);
                    }
            }
        }
    }
}
