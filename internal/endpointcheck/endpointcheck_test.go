package endpointcheck

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/proxy"
)

var _ Caller = (*proxy.Dispatcher)(nil)

// shop is a cart service. Copies are consistent only if they share a store.
type shop struct {
	mu     sync.Mutex
	carts  map[string][]string
	logins map[string]bool
	calls  int
}

func newShop() *shop { return &shop{carts: map[string][]string{}, logins: map[string]bool{}} }

func (s *shop) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	session := r.Header.Get("Mesh-Check-Session")
	if session == "" || r.Header.Get("Mesh-Endpoint-Check") != "true" {
		http.Error(w, "missing marker", http.StatusBadRequest)
		return
	}
	reply := map[string]any{"request_id": s.calls, "session": session, "items": s.carts[session]}
	switch r.Method + " " + r.URL.Path {
	case "POST /cart/items":
		var in struct{ SKU string }
		_ = json.NewDecoder(r.Body).Decode(&in)
		s.carts[session] = append(s.carts[session], in.SKU)
		reply["items"] = s.carts[session]
	case "GET /cart", "GET /static":
	case "GET /carts/" + session:
		if len(s.carts[session]) == 0 {
			w.WriteHeader(http.StatusNotFound)
		}
	case "POST /login":
		s.logins[session] = true
		http.SetCookie(w, &http.Cookie{Name: "sid", Value: session, Path: "/"})
	case "GET /me":
		if c, err := r.Cookie("sid"); err != nil || !s.logins[c.Value] {
			w.WriteHeader(http.StatusUnauthorized)
		}
	case "GET /text":
		_, _ = io.WriteString(w, strings.Join(s.carts[session], ","))
		return
	}
	_ = json.NewEncoder(w).Encode(reply)
}

// fakeCaller runs each copy in memory.
type fakeCaller struct {
	copies   []core.ServiceCopy
	handlers map[core.CopyID]*shop
}

func newCaller(shops ...*shop) *fakeCaller {
	f := &fakeCaller{handlers: map[core.CopyID]*shop{}}
	for i, s := range shops {
		id := core.CopyID(fmt.Sprintf("n%d/shop/x", i))
		f.copies = append(f.copies, core.ServiceCopy{ID: id, Service: "shop"})
		f.handlers[id] = s
	}
	return f
}

func (f *fakeCaller) Routable(string) []core.ServiceCopy { return f.copies }

func (f *fakeCaller) DispatchTo(_ context.Context, id core.CopyID, req *http.Request) (*http.Response, error) {
	h, ok := f.handlers[id]
	if !ok {
		return nil, core.ErrNotSent
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func post(path, body string) Step {
	return Step{Method: "POST", Path: path, Body: json.RawMessage(body)}
}

func get(path string) Step { return Step{Method: "GET", Path: path} }

func TestFindsStateKeptInOneCopy(t *testing.T) {
	add := post("/cart/items", `{"sku":"book"}`)
	tests := []struct {
		name  string
		steps []Step
		step  int // first finding
		want  string
	}{
		{"cart", []Step{add, get("/cart")}, 1, "items"},
		// With two copies, alternating would run both cart steps on one copy.
		{"cart at an even distance", []Step{add, get("/static"), get("/cart")}, 1, "items"},
		{"far apart", []Step{add, get("/me"), get("/me"), get("/me"), get("/carts/{session}")}, 1, "items"},
		{"status", []Step{add, get("/carts/{session}")}, 1, "status 200"},
		{"login", []Step{post("/login", `{}`), get("/me")}, 1, "status 200 on a single copy, but 401"},
		{"text", []Step{add, get("/text")}, 1, "body"},
	}
	for _, tt := range tests {
		for _, n := range []int{2, 3} {
			t.Run(fmt.Sprintf("%s, %d copies", tt.name, n), func(t *testing.T) {
				shops := make([]*shop, n)
				for i := range shops {
					shops[i] = newShop()
				}
				report, err := New(newCaller(shops...)).Run(t.Context(), Request{Service: "shop", Steps: tt.steps, ConfirmTestData: true})
				if err != nil {
					t.Fatal(err)
				}
				if report.Consistent || len(report.Findings) == 0 {
					t.Fatalf("nothing found: %+v", report)
				}
				f := report.Findings[0]
				if f.Step != tt.step || f.Path != tt.steps[tt.step].Path || !strings.Contains(f.Detail, tt.want) {
					t.Errorf("got %+v, want step %d with %q", f, tt.step, tt.want)
				}
				if last := report.Findings[len(report.Findings)-1]; last.Step != len(tt.steps)-1 {
					t.Errorf("the last step was not reported: %+v", report.Findings)
				}
				if strings.Contains(fmt.Sprint(report), "book") {
					t.Errorf("the report shows body contents: %+v", report)
				}
			})
		}
	}
}

func TestSharedStateIsConsistent(t *testing.T) {
	s := newShop() // both copies use one store; request_id and session still vary
	steps := []Step{post("/cart/items", `{"sku":"a"}`), get("/cart"), post("/login", `{}`), get("/me"), get("/text")}
	report, err := New(newCaller(s, s)).Run(t.Context(), Request{Service: "shop", Steps: steps, ConfirmTestData: true})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Consistent || report.Findings == nil || len(report.Findings) != 0 {
		t.Errorf("got %+v", report)
	}
}

func TestRefusedRequests(t *testing.T) {
	ok := []Step{get("/cart")}
	tests := []struct {
		name   string
		copies int
		req    Request
		want   error
	}{
		{"not confirmed", 2, Request{Service: "shop", Steps: ok}, core.ErrInvalid},
		{"no steps", 2, Request{Service: "shop", ConfirmTestData: true}, core.ErrInvalid},
		{"too many steps", 2, Request{Service: "shop", Steps: make([]Step, 51), ConfirmTestData: true}, core.ErrInvalid},
		{"bad service", 2, Request{Service: "../x", Steps: ok, ConfirmTestData: true}, core.ErrInvalid},
		{"bad method", 2, Request{Service: "shop", Steps: []Step{{Method: "CONNECT", Path: "/"}}, ConfirmTestData: true}, core.ErrInvalid},
		{"bad path", 2, Request{Service: "shop", Steps: []Step{get("cart")}, ConfirmTestData: true}, core.ErrInvalid},
		{"no copy", 0, Request{Service: "shop", Steps: ok, ConfirmTestData: true}, core.ErrNoHealthyCopy},
		{"one copy", 1, Request{Service: "shop", Steps: ok, ConfirmTestData: true}, core.ErrConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shops := make([]*shop, tt.copies)
			for i := range shops {
				shops[i] = newShop()
			}
			if _, err := New(newCaller(shops...)).Run(t.Context(), tt.req); !errors.Is(err, tt.want) {
				t.Errorf("got %v, want %v", err, tt.want)
			}
		})
	}
}

func TestCompareJSON(t *testing.T) {
	tests := []struct{ name, want, again, got, detail string }{
		{"equal", `{"a":[1,{"b":null}]}`, `{"a":[1,{"b":null}]}`, `{"a":[1,{"b":null}]}`, ""},
		{"volatile field", `{"id":1,"a":2}`, `{"id":2,"a":2}`, `{"id":3,"a":2}`, ""},
		{"volatile and real", `{"id":1,"a":2}`, `{"id":2,"a":2}`, `{"id":3,"a":4}`, "a"},
		{"nested", `{"a":{"b":[1,2]}}`, `{"a":{"b":[1,2]}}`, `{"a":{"b":[1,3]}}`, "a.b[1]"},
		{"missing", `{"a":1}`, `{"a":1}`, `{}`, "a"},
		{"added", `{}`, `{}`, `{"a":1}`, "a"},
		{"type", `{"a":1}`, `{"a":1}`, `{"a":[1]}`, "a"},
		{"whole body", `[1]`, `[1]`, `[1,2]`, "body"},
		{"large numbers", `9007199254740993`, `9007199254740993`, `9007199254740992`, "body"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			detail := compare(parse(200, []byte(tt.want)), parse(200, []byte(tt.again)), parse(200, []byte(tt.got)))
			if _, fields, _ := strings.Cut(detail, ": "); fields != tt.detail {
				t.Errorf("got %q, want %q", detail, tt.detail)
			}
		})
	}
}
