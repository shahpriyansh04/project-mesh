package proxy

import (
	"fmt"
	"net"
	"net/http"
	"net/textproto"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

const (
	headerServedBy = "Mesh-Served-By"
	headerError    = "Mesh-Error"
	headerKey      = "Idempotency-Key"
	maxKeyLen      = 255
)

// hopByHop lists the headers that concern one connection only. Expect is
// included because the mesh itself answers "100-continue".
var hopByHop = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade", "Expect",
}

// meshOnly lists response headers that only the mesh may set, so that clients
// can trust them.
var meshOnly = []string{headerServedBy, headerError, "Mesh-Idempotent-Replay", "Mesh-Body-Omitted"}

func removeHopByHop(h http.Header) {
	for _, line := range h["Connection"] {
		for name := range strings.SplitSeq(line, ",") {
			if name = textproto.TrimString(name); name != "" {
				h.Del(name)
			}
		}
	}
	for _, name := range hopByHop {
		delete(h, name)
	}
}

func cleanResponseHeader(h http.Header) {
	removeHopByHop(h)
	for _, name := range meshOnly {
		delete(h, name)
	}
}

// addForwarded records the client in the usual X-Forwarded headers.
func addForwarded(h http.Header, r *http.Request) {
	client, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		if prior := h["X-Forwarded-For"]; len(prior) > 0 {
			client = strings.Join(prior, ", ") + ", " + client
		}
		h.Set("X-Forwarded-For", client)
	}
	h.Set("X-Forwarded-Host", r.Host)
	proto := "http"
	if r.TLS != nil {
		proto = "https"
	}
	h.Set("X-Forwarded-Proto", proto)
}

// wantsUpgrade reports whether the client asks for another protocol. An offer
// of HTTP/2 does not count: Java's HttpClient sends one by default, and a
// server may ignore it.
func wantsUpgrade(h http.Header) bool {
	for _, line := range h["Upgrade"] {
		for proto := range strings.SplitSeq(line, ",") {
			if proto = textproto.TrimString(proto); proto != "" && !strings.EqualFold(proto, "h2c") {
				return true
			}
		}
	}
	return false
}

// idempotencyKey returns the request's key, or "" if it has none.
func idempotencyKey(h http.Header) (string, error) {
	values := h[headerKey]
	if len(values) == 0 {
		return "", nil
	}
	if len(values) > 1 {
		return "", fmt.Errorf("%s must be sent once", headerKey)
	}
	key := values[0]
	if len(key) < 1 || len(key) > maxKeyLen {
		return "", fmt.Errorf("%s must have 1 to %d characters", headerKey, maxKeyLen)
	}
	for i := range len(key) {
		if key[i] < ' ' || key[i] > '~' {
			return "", fmt.Errorf("%s may contain printable ASCII characters only", headerKey)
		}
	}
	if strings.HasPrefix(key, core.TaskKeyPrefix) {
		return "", fmt.Errorf("%s must not start with %s, which is reserved for agent tasks", headerKey, core.TaskKeyPrefix)
	}
	return key, nil
}

// latin1Prefix marks a field whose values are not UTF-8, which protobuf strings
// cannot carry. Every byte is then sent as one rune. A colon cannot appear in a
// real header name.
const latin1Prefix = "latin1:"

func encodeHeader(h http.Header) []*meshv1.HeaderField {
	fields := make([]*meshv1.HeaderField, 0, len(h))
	for name, values := range h {
		f := &meshv1.HeaderField{Name: name, Values: values}
		if slices.ContainsFunc(values, func(v string) bool { return !utf8.ValidString(v) }) {
			f.Name = latin1Prefix + name
			f.Values = make([]string, len(values))
			for i, v := range values {
				f.Values[i] = bytesToRunes(v)
			}
		}
		fields = append(fields, f)
	}
	return fields
}

func decodeHeader(fields []*meshv1.HeaderField) http.Header {
	h := make(http.Header, len(fields))
	for _, f := range fields {
		name, encoded := strings.CutPrefix(f.GetName(), latin1Prefix)
		values := f.GetValues()
		if encoded {
			for i, v := range values {
				values[i] = runesToBytes(v)
			}
		}
		h[name] = values
	}
	return h
}

func bytesToRunes(s string) string {
	var b strings.Builder
	for i := range len(s) {
		b.WriteRune(rune(s[i]))
	}
	return b.String()
}

func runesToBytes(s string) string {
	out := make([]byte, 0, len(s))
	for _, r := range s {
		out = append(out, byte(r)) //nolint:gosec // bytesToRunes produces runes below 256 only
	}
	return string(out)
}

// escapeNonASCII percent-encodes raw bytes that a sloppy client left in a query.
func escapeNonASCII(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	var b strings.Builder
	for i := range len(s) {
		if s[i] < utf8.RuneSelf {
			b.WriteByte(s[i])
		} else {
			fmt.Fprintf(&b, "%%%02X", s[i])
		}
	}
	return b.String()
}
