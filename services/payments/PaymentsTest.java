import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Checks the payments service from outside, as separate processes. See ../README.md. */
public final class PaymentsTest {
    private static final HttpClient CLIENT = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private static final String CHARGE = "{\"order_id\":\"o-1\",\"amount\":1250}";
    private static int failures;

    private interface Check {
        void run(Path ledger) throws Exception;
    }

    public static void main(String[] args) throws Exception {
        check("a charge can be read back", PaymentsTest::chargeAndRead);
        check("bad input is refused", PaymentsTest::badInput);
        check("the service itself does not deduplicate", PaymentsTest::naive);
        check("copies share the ledger", PaymentsTest::sharedLedger);
        check("a crash before charging is not done and can be retried", PaymentsTest::crashBefore);
        check("a crash after charging is completed", PaymentsTest::crashAfter);
        check("not_done cancels a slow attempt", PaymentsTest::fenceStopsSlowAttempt);
        check("a late attempt and the retry charge once", PaymentsTest::lateAttemptAfterFence);
        check("a private ledger is unsure", PaymentsTest::privateLedger);
        check("faults are off by default", PaymentsTest::faultsOff);
        check("a torn line is dropped", PaymentsTest::tornLine);
        if (failures > 0) {
            System.out.println(failures + " failed");
            System.exit(1);
        }
        System.out.println("all passed");
    }

    private static void chargeAndRead(Path ledger) throws Exception {
        try (Copy copy = new Copy(ledger, true)) {
            HttpResponse<String> made = copy.charge("k1", null);
            equal(201, made.statusCode());
            String id = made.body().split("\"")[3];
            equal(made.body(), copy.get("/" + id).body());
            contains(copy.get("/").body(), "\"total\":1");
            contains(copy.get("/").body(), "\"amount\":1250");
            contains(copy.get("/health").body(), "ok");
            equal(404, copy.get("/nope").statusCode());
            equal(400, copy.get("/status").statusCode());
        }
    }

    private static void badInput(Path ledger) throws Exception {
        try (Copy copy = new Copy(ledger, true)) {
            for (String body : List.of("", "{", "[]", "{}", "{\"amount\":0}", "{\"amount\":1.5}", "{\"amount\":\"1\"}",
                    "{\"amount\":1}x", "{\"amount\":1,}", "{\"amount\":1,\"fault\":\"nope\"}")) {
                equal(400, copy.post(body, Map.of()).statusCode());
            }
            equal(201, copy.post(" { \"order_id\" : \"\\u00e9\\\"\\n\" , \"amount\" : 1 , \"x\" : null } ", Map.of())
                    .statusCode());
            contains(copy.get("/").body(), "\"order_id\":\"\u00e9\\\"\\u000a\"");
        }
    }

    private static void naive(Path ledger) throws Exception {
        try (Copy copy = new Copy(ledger, true)) {
            copy.charge("k1", null);
            copy.charge("k1", null);
            contains(copy.get("/?key=k1").body(), "\"total\":2,\"attempts\":2");
        }
    }

    private static void sharedLedger(Path ledger) throws Exception {
        try (Copy a = new Copy(ledger, true); Copy b = new Copy(ledger, true)) {
            List<CompletableFuture<HttpResponse<String>>> running = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                running.add((i % 2 == 0 ? a : b).chargeAsync("k" + i, null));
            }
            for (CompletableFuture<HttpResponse<String>> r : running) {
                equal(201, r.get(30, TimeUnit.SECONDS).statusCode());
            }
            contains(a.get("/").body(), "\"total\":100");
            contains(b.get("/").body(), "\"total\":100");
            String key = "a b&c=%2F\u20ac"; // as the mesh would escape it
            equal(200, a.get("/status?key=a+b%26c%3D%252F%E2%82%AC").statusCode());
            contains(Files.readString(ledger), "FENCED\t" + java.net.URLEncoder.encode(key, "UTF-8"));
        }
    }

    private static void crashBefore(Path ledger) throws Exception {
        try (Copy a = new Copy(ledger, true); Copy b = new Copy(ledger, true)) {
            a.crash("k1", "crash-before-charge");
            equal("{\"outcome\":\"not_done\"}", b.get("/status?key=k1").body());
            equal("{\"outcome\":\"not_done\"}", b.get("/status?key=k1").body());
            equal(201, b.charge("k1", null).statusCode());
            contains(b.get("/status?key=k1").body(), "completed");
            contains(b.get("/?key=k1").body(), "\"total\":1,\"attempts\":2");
        }
    }

    private static void crashAfter(Path ledger) throws Exception {
        try (Copy a = new Copy(ledger, true); Copy b = new Copy(ledger, true)) {
            a.crash("k1", "crash-after-charge");
            String verdict = b.get("/status?key=k1").body();
            contains(verdict, "{\"outcome\":\"completed\",\"response\":{\"status_code\":201,"
                    + "\"content_type\":\"application/json\",\"body\":{\"id\":\"p-");
            contains(b.get("/?key=k1").body(), "\"total\":1,\"attempts\":1");
        }
    }

    private static void fenceStopsSlowAttempt(Path ledger) throws Exception {
        try (Copy a = new Copy(ledger, true); Copy b = new Copy(ledger, true)) {
            CompletableFuture<HttpResponse<String>> slow = a.chargeAsync("k1", "slow-before-charge");
            awaitAttempts(b, 1);
            equal("{\"outcome\":\"not_done\"}", b.get("/status?key=k1").body());
            equal(409, slow.get(30, TimeUnit.SECONDS).statusCode());
            contains(b.get("/?key=k1").body(), "\"total\":0,\"attempts\":1");
            equal(201, b.charge("k1", null).statusCode());
        }
    }

    private static void lateAttemptAfterFence(Path ledger) throws Exception {
        try (Copy a = new Copy(ledger, true); Copy b = new Copy(ledger, true)) {
            equal("{\"outcome\":\"not_done\"}", b.get("/status?key=k1").body());
            CompletableFuture<HttpResponse<String>> late = a.chargeAsync("k1", "slow-before-charge");
            awaitAttempts(b, 1);
            HttpResponse<String> retry = b.charge("k1", null);
            equal(201, retry.statusCode());
            equal(retry.body(), late.get(30, TimeUnit.SECONDS).body());
            contains(b.get("/?key=k1").body(), "\"total\":1,\"attempts\":2");
        }
    }

    private static void privateLedger(Path ledger) throws Exception {
        try (Copy copy = new Copy(null, true)) {
            equal("{\"outcome\":\"unsure\"}", copy.get("/status?key=k1").body());
            copy.charge("k1", null);
            contains(copy.get("/status?key=k1").body(), "completed");
        }
    }

    private static void faultsOff(Path ledger) throws Exception {
        try (Copy copy = new Copy(ledger, false)) {
            equal(201, copy.charge("k1", "crash-before-charge").statusCode());
        }
    }

    private static void tornLine(Path ledger) throws Exception {
        try (Copy copy = new Copy(ledger, true)) {
            copy.charge("k1", null);
            Files.writeString(ledger, "CHARGED\tk2\tp-", StandardOpenOption.APPEND);
            equal(201, copy.charge("k3", null).statusCode());
        }
        try (Copy copy = new Copy(ledger, true)) {
            contains(copy.get("/").body(), "\"total\":2");
        }
    }

    private static void awaitAttempts(Copy copy, int count) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!copy.get("/?key=k1").body().contains("\"attempts\":" + count)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the attempt never started");
            }
            Thread.sleep(10);
        }
    }

    private static void check(String name, Check check) throws IOException {
        Path dir = Files.createTempDirectory("payments-test");
        Path ledger = dir.resolve("ledger.tsv");
        try {
            check.run(ledger);
            System.out.println("ok    " + name);
        } catch (Exception | AssertionError e) {
            failures++;
            System.out.println("FAIL  " + name + ": " + e);
        } finally {
            Files.deleteIfExists(ledger);
            Files.deleteIfExists(dir);
        }
    }

    private static void equal(Object want, Object got) {
        if (!want.equals(got)) {
            throw new AssertionError("got " + got + ", want " + want);
        }
    }

    private static void contains(String text, String part) {
        if (!text.contains(part)) {
            throw new AssertionError("no " + part + " in " + text);
        }
    }

    /** One running process of the service. */
    private static final class Copy implements AutoCloseable {
        private final Process process;
        private final String url;

        Copy(Path ledger, boolean faults) throws Exception {
            int port;
            try (ServerSocket socket = new ServerSocket(0)) {
                port = socket.getLocalPort();
            }
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            ProcessBuilder builder = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), "Payments");
            Map<String, String> env = builder.environment();
            env.put("HOST", "127.0.0.1");
            env.put("PORT", Integer.toString(port));
            env.put("LEDGER_PATH", ledger == null ? "" : ledger.toString());
            env.put("ENABLE_TEST_FAULTS", faults ? "1" : "");
            process = builder.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            url = "http://127.0.0.1:" + port;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                try {
                    get("/health");
                    return;
                } catch (IOException e) {
                    if (System.nanoTime() > deadline || !process.isAlive()) {
                        process.destroyForcibly();
                        throw e;
                    }
                    Thread.sleep(20);
                }
            }
        }

        HttpResponse<String> get(String path) throws Exception {
            return CLIENT.send(HttpRequest.newBuilder(URI.create(url + path)).timeout(Duration.ofSeconds(30)).build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> post(String body, Map<String, String> headers) throws Exception {
            return CLIENT.send(request(body, headers), HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> charge(String key, String fault) throws Exception {
            return post(CHARGE, headers(key, fault));
        }

        CompletableFuture<HttpResponse<String>> chargeAsync(String key, String fault) {
            return CLIENT.sendAsync(request(CHARGE, headers(key, fault)), HttpResponse.BodyHandlers.ofString());
        }

        void crash(String key, String fault) throws Exception {
            try {
                throw new AssertionError("got " + charge(key, fault).statusCode() + ", want a crash");
            } catch (IOException expected) {
                if (!process.waitFor(20, TimeUnit.SECONDS)) {
                    throw new AssertionError("the process is still running");
                }
            }
        }

        private Map<String, String> headers(String key, String fault) {
            return fault == null ? Map.of("Idempotency-Key", key)
                    : Map.of("Idempotency-Key", key, "X-Test-Fault", fault, "X-Test-Delay-Ms", "1500");
        }

        private HttpRequest request(String body, Map<String, String> headers) {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url + "/"))
                    .timeout(Duration.ofSeconds(30)).POST(HttpRequest.BodyPublishers.ofString(body));
            headers.forEach(builder::header);
            return builder.build();
        }

        @Override
        public void close() {
            process.destroyForcibly().onExit().join();
        }
    }
}
