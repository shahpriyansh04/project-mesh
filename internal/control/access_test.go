package control_test

import (
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/control"
)

// clock is a settable time source.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Now()} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func (c *clock) use(o *control.Options) { o.Now = c.now }

func (f *fixture) login() {
	f.t.Helper()
	a := f.want(http.StatusNoContent, "POST", "/api/v1/login", map[string]string{"password": password})
	cookies := (&http.Response{Header: a.header}).Cookies()
	if len(cookies) != 1 {
		f.t.Fatalf("cookies = %v", cookies)
	}
	f.cookie = cookies[0]
}

type sessionJSON struct {
	LoginRequired bool `json:"login_required"`
	Authenticated bool `json:"authenticated"`
}

func TestLoopbackNeedsNoLogin(t *testing.T) {
	f := newFixture(t, loopback)
	if s := get[sessionJSON](f, "/api/v1/session"); s.LoginRequired || !s.Authenticated {
		t.Errorf("session = %+v", s)
	}
	f.want(http.StatusOK, "GET", "/api/v1/status", nil)
}

func TestLogin(t *testing.T) {
	c := newClock()
	f := newFixture(t, public, c.use)
	if s := get[sessionJSON](f, "/api/v1/session"); !s.LoginRequired || s.Authenticated {
		t.Errorf("session = %+v", s)
	}
	for _, call := range [][2]string{
		{"GET", "/api/v1/status"}, {"GET", "/api/v1/nodes"}, {"DELETE", "/api/v1/nodes/n2"},
		{"GET", "/api/v1/nodes/n2/removal-check"}, {"POST", "/api/v1/join-tokens"}, {"GET", "/api/v1/services"},
		{"POST", "/api/v1/services"}, {"DELETE", "/api/v1/copies"}, {"GET", "/api/v1/rules"}, {"PUT", "/api/v1/rules"},
		{"DELETE", "/api/v1/rules"}, {"GET", "/api/v1/config"}, {"GET", "/api/v1/requests"}, {"GET", "/api/v1/mesh-requests"}, {"GET", "/api/v1/events"},
		{"GET", "/api/v1/idempotency"}, {"POST", "/api/v1/idempotency/resolve"}, {"POST", "/api/v1/endpoint-checks"},
		{"GET", "/api/v1/faults"}, {"PUT", "/api/v1/faults"}, {"DELETE", "/api/v1/faults"}, {"GET", "/api/v1/stream"},
		{"POST", "/api/v1/logout"}, {"GET", "/api/v1/tasks"}, {"POST", "/api/v1/tasks"}, {"GET", "/api/v1/tasks/t1"},
		{"POST", "/api/v1/tasks/t1/cancel"}, {"POST", "/api/v1/tasks/t1/steps/1/decide"},
	} {
		if code := f.want(http.StatusUnauthorized, call[0], call[1], nil).code(t); code != "login_required" {
			t.Errorf("%v: code = %s", call, code)
		}
	}
	for _, wrong := range []string{"", "nope", strings.Repeat("x", 100)} {
		a := f.want(http.StatusUnauthorized, "POST", "/api/v1/login", map[string]string{"password": wrong})
		if a.code(t) != "wrong_password" || a.header.Get("Set-Cookie") != "" {
			t.Errorf("wrong password: %s %v", a.body, a.header)
		}
	}

	f.login()
	if ck := f.cookie; !ck.HttpOnly || ck.SameSite != http.SameSiteStrictMode || ck.Path != "/" || len(ck.Value) < 40 {
		t.Errorf("cookie = %+v", ck)
	}
	f.want(http.StatusOK, "GET", "/api/v1/status", nil)
	f.want(http.StatusNoContent, "POST", "/api/v1/logout", nil)
	f.want(http.StatusUnauthorized, "GET", "/api/v1/status", nil)

	f.login()
	c.advance(11 * time.Hour)
	f.want(http.StatusOK, "GET", "/api/v1/status", nil)
	c.advance(2 * time.Hour)
	f.want(http.StatusUnauthorized, "GET", "/api/v1/status", nil)
}

func TestLoginRateLimit(t *testing.T) {
	c := newClock()
	f := newFixture(t, public, c.use)
	try := func(pw string) answer { return f.call("POST", "/api/v1/login", map[string]string{"password": pw}) }
	for i := range 5 {
		if a := try("nope"); a.status != http.StatusUnauthorized {
			t.Fatalf("attempt %d = %d", i, a.status)
		}
	}
	a := try(password)
	if a.status != http.StatusTooManyRequests || a.header.Get("Retry-After") == "" {
		t.Fatalf("attempt 6 = %d %v, want 429 with Retry-After", a.status, a.header)
	}
	c.advance(11 * time.Second)
	if a := try(password); a.status != http.StatusNoContent {
		t.Fatalf("after waiting: %d", a.status)
	}
}

func TestForeignCallersAreRefused(t *testing.T) {
	f := newFixture(t, loopback)
	hostname := strings.TrimPrefix(f.url, "http://")
	host := func(h string) func(*http.Request) { return func(r *http.Request) { r.Host = h } }
	header := func(k, v string) func(*http.Request) { return func(r *http.Request) { r.Header.Set(k, v) } }
	const rule = `{"method":"POST","path":"/users","idempotency_key":"required"}`
	tests := []struct {
		name   string
		method string
		change func(*http.Request)
		code   string
	}{
		{"rebound name", "GET", host("evil.example:8081"), "forbidden_host"},
		{"other address", "GET", host("192.168.1.99:8081"), "forbidden_host"},
		{"unspecified address", "GET", host("0.0.0.0:8081"), "forbidden_host"},
		{"localhost prefix", "GET", host("localhost.evil.example"), "forbidden_host"},
		{"localhost", "GET", host("localhost:8081"), ""},
		{"loopback", "GET", host("127.0.0.1"), ""},
		{"IPv6 loopback", "GET", host("[::1]:8081"), ""},
		{"advertised", "GET", host("192.168.1.10:8081"), ""},
		{"no origin", "PUT", func(*http.Request) {}, ""},
		{"own origin", "PUT", header("Origin", "http://"+hostname), ""},
		{"foreign origin", "PUT", header("Origin", "http://evil.example"), "forbidden_origin"},
		{"other local port", "PUT", header("Origin", "http://127.0.0.1:1"), "forbidden_origin"},
		{"opaque origin", "PUT", header("Origin", "null"), "forbidden_origin"},
		{"cross-site fetch", "PUT", header("Sec-Fetch-Site", "cross-site"), "forbidden_origin"},
		{"foreign link", "GET", header("Origin", "http://evil.example"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body any
			if tt.method == "PUT" {
				body = rule
			}
			a := f.call(tt.method, "/api/v1/rules", body, tt.change)
			switch {
			case tt.code == "" && a.status != http.StatusOK:
				t.Errorf("answer = %d %s", a.status, a.body)
			case tt.code != "" && (a.status != http.StatusForbidden || a.code(t) != tt.code):
				t.Errorf("answer = %d %s, want 403 %s", a.status, a.body, tt.code)
			}
		})
	}
}

func TestLoginStateIsBounded(t *testing.T) {
	if n := control.LimiterClients(3000); n > 1024 {
		t.Errorf("the limiter remembers %d clients", n)
	}
	if n := control.SessionCount(600); n > 256 {
		t.Errorf("%d sessions are kept", n)
	}
}
