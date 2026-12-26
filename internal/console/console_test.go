package console

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"charm.land/bubbles/v2/cursor"
	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"golang.org/x/crypto/bcrypt"

	"github.com/shahpriyansh04/project-mesh/internal/control"
	"github.com/shahpriyansh04/project-mesh/internal/control/controltest"
	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// startMesh serves three voters, with payments on two of them.
func startMesh(t *testing.T, password string) (*controltest.Mesh, *Client) {
	t.Helper()
	m, err := controltest.NewMesh(t.Context(), "n1", "laptop-a")
	must(t, err)
	for _, id := range []core.NodeID{"n2", "n3"} {
		must(t, m.AddNode(t.Context(), core.Node{ID: id, Name: "laptop-" + string(id), PeerAddr: "192.168.1.11:7443"}, true))
	}
	for i, id := range []core.NodeID{"n1", "n2"} {
		_, err := m.AddCopy(t.Context(), id, "payments", 9001+i, true)
		must(t, err)
	}
	listen := "127.0.0.1:8081"
	opts := m.Options(listen)
	if password != "" {
		hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
		must(t, err)
		opts = m.Options("0.0.0.0:8081")
		opts.PasswordHash = string(hash)
	}
	s, err := control.New(opts)
	must(t, err)
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(func() {
		must(t, s.Close())
		ts.Close()
	})
	client, err := NewClient(strings.TrimPrefix(ts.URL, "http://"))
	must(t, err)
	return m, client
}

func TestLogin(t *testing.T) {
	_, client := startMesh(t, "correct horse")
	ctx := t.Context()
	if err := client.Check(ctx); !errors.Is(err, ErrLoginRequired) {
		t.Fatalf("before login: %v", err)
	}
	if err := client.Login(ctx, "wrong"); !errors.Is(err, ErrWrongPassword) {
		t.Fatalf("wrong password: %v", err)
	}
	must(t, client.Login(ctx, "correct horse"))
	must(t, client.Check(ctx))
	_, err := client.Snapshot(ctx)
	must(t, err)
}

func TestNotRunning(t *testing.T) {
	ts := httptest.NewServer(nil)
	address := strings.TrimPrefix(ts.URL, "http://")
	ts.Close()
	client, err := NewClient(address)
	must(t, err)
	if err := client.Check(t.Context()); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("got %v", err)
	}
}

func TestClientReachesUnspecifiedAddressLocally(t *testing.T) {
	for listen, want := range map[string]string{
		"0.0.0.0:8081": "http://127.0.0.1:8081", ":8081": "http://127.0.0.1:8081", "192.168.1.10:80": "http://192.168.1.10:80",
	} {
		c, err := NewClient(listen)
		must(t, err)
		if c.URL() != want {
			t.Errorf("%s: got %s, want %s", listen, c.URL(), want)
		}
	}
}

func TestHealth(t *testing.T) {
	m, client := startMesh(t, "")
	read := func() health {
		t.Helper()
		s, err := client.Snapshot(t.Context())
		must(t, err)
		return assess(s)
	}
	check := func(h health, of tone, headline string, findings ...string) {
		t.Helper()
		var titles []string
		for _, f := range h.findings {
			titles = append(titles, f.title)
		}
		if h.tone != of || h.headline != headline || !slices.Equal(titles, findings) {
			t.Fatalf("got %v %q %q, want %v %q %q", h.tone, h.headline, titles, of, headline, findings)
		}
	}
	check(read(), toneOK, "All is well")
	m.Membership.Set("n2", core.Suspected, time.Now())
	check(read(), toneWarn, "Checking on laptop-n2", "laptop-n2 is slow to answer")
	m.Membership.Set("n2", core.Dead, time.Now())
	h := read()
	check(h, toneWarn, "Still answering, with laptop-n2 down", "laptop-n2 is down")
	if !strings.Contains(h.detail, "If one more voting machine stops") {
		t.Errorf("detail does not warn about the majority: %q", h.detail)
	}
	m.Membership.Set("n1", core.Dead, time.Now())
	if h := read(); h.tone != toneBad || h.headline != "Protected requests are stopped" {
		t.Errorf("without a majority: %+v", h)
	}
}

func TestLostCopiesAreOneProblemOfTheirMachine(t *testing.T) {
	m, client := startMesh(t, "")
	for i, name := range []string{"cart", "email"} {
		_, err := m.AddCopy(t.Context(), "n3", name, 9100+i, true)
		must(t, err)
	}
	m.Membership.Set("n3", core.Dead, time.Now())
	s, err := client.Snapshot(t.Context())
	must(t, err)
	h := assess(s)
	if h.headline != "2 services are not answering" || len(h.findings) != 1 || !strings.Contains(h.findings[0].detail, "cart and email") {
		t.Fatalf("got %+v", h)
	}
}

func requestsAt(now time.Time, first uint64, ages ...time.Duration) []events.Event {
	var out []events.Event // newest first
	for i, a := range ages {
		out = append(out, events.Event{
			Seq: first - uint64(i), Time: now.Add(-a),
			Request: &events.Request{Copy: "n1/payments/x", Status: 200, DurationMS: 10},
		})
	}
	return out
}

func TestTrafficKeepsOneMinuteWithoutDuplicates(t *testing.T) {
	now := time.Now()
	var tr traffic
	tr.add(requestsAt(now, 3, time.Second, 2*time.Second, 59*time.Second), now)
	later := now.Add(5 * time.Second)
	tr.add(requestsAt(later, 4, 0, 6*time.Second, 7*time.Second), later)
	if len(tr.entries) != 3 || tr.entries[0].Seq != 4 {
		t.Fatalf("got %+v", tr.entries)
	}
	tr.add(requestsAt(later, 1, 0), later) // the node has restarted
	if len(tr.entries) != 1 || tr.entries[0].Seq != 1 {
		t.Fatalf("after a restart: %+v", tr.entries)
	}
}

func TestRateWhenTheHistoryIsShorterThanAMinute(t *testing.T) {
	now := time.Now()
	ages := make([]time.Duration, requestHistory)
	for i := range ages {
		ages[i] = time.Duration(i) * 10 * time.Second / (requestHistory - 1)
	}
	var tr traffic
	tr.add(requestsAt(now, 1000, ages...), now)
	if f := figuresOf(tr.entries, tr.span(now)); f.perMinute != 1200 {
		t.Fatalf("200 requests in 10 s: got %d a minute, want 1200", f.perMinute)
	}
}

func TestChartPlacesRequestsAndSilence(t *testing.T) {
	now := time.Now()
	entries := requestsAt(now, 2, 0, 59*time.Second)
	entries[0].Request.DurationMS = 5000 // clamped to the top
	entries[1].Request.DurationMS = 0.01 // clamped to the bottom
	lines := newTheme(true).chart(Node{Liveness: core.Alive}, entries, now, 20, 3)
	top, bottom := []rune(ansi.Strip(lines[0])), []rune(ansi.Strip(lines[2]))
	if len(top) != 20 || top[19] == ' ' || bottom[0] == ' ' {
		t.Fatalf("got %q", lines)
	}
	since := now.Add(-30 * time.Second)
	lines = newTheme(true).chart(Node{Liveness: core.Dead, Since: &since}, entries, now, 40, 3)
	if got := []rune(ansi.Strip(lines[1])); got[20] != '┊' || !strings.Contains(string(got), "no answer") {
		t.Fatalf("got %q", string(got))
	}
}

// screen drives a model without a terminal.
type screen struct {
	t *testing.T
	m *model
}

func newScreen(t *testing.T, client *Client, exited <-chan error, width, height int) *screen {
	s := &screen{t, newModel(t.Context(), Options{Client: client, Exited: exited})}
	s.send(tea.WindowSizeMsg{Width: width, Height: height})
	s.refresh()
	return s
}

func (s *screen) refresh() { s.send(s.m.poll(s.t.Context())) }

// send delivers a message and returns what its command delivers. Timers of
// polls and blinking cursors are left out.
func (s *screen) send(msg tea.Msg) tea.Cmd {
	_, cmd := s.m.Update(msg)
	return cmd
}

func (s *screen) press(keys ...string) tea.Cmd {
	var cmd tea.Cmd
	for _, k := range keys {
		msg := tea.KeyPressMsg{Code: []rune(k)[0], Text: k}
		switch k {
		case "enter":
			msg = tea.KeyPressMsg{Code: tea.KeyEnter}
		case "tab":
			msg = tea.KeyPressMsg{Code: tea.KeyTab}
		case "esc":
			msg = tea.KeyPressMsg{Code: tea.KeyEscape}
		case "left":
			msg = tea.KeyPressMsg{Code: tea.KeyLeft}
		}
		cmd = s.send(msg)
	}
	return cmd
}

// settle runs commands, as Bubble Tea would, until the form is closed and its
// action has reported back.
func (s *screen) settle(cmd tea.Cmd) {
	s.t.Helper()
	for range 20 {
		if cmd == nil {
			return
		}
		msg := cmd()
		if batch, ok := msg.(tea.BatchMsg); ok {
			for _, c := range batch {
				s.settle(c)
			}
			return
		}
		if _, ok := msg.(cursor.BlinkMsg); ok {
			return // a cursor blinks forever
		}
		cmd = s.send(msg)
	}
}

func (s *screen) text() string { return ansi.Strip(s.m.render()) }

func (s *screen) wants(parts ...string) {
	s.t.Helper()
	text := s.text()
	for _, p := range parts {
		if !strings.Contains(text, p) {
			s.t.Fatalf("screen lacks %q:\n%s", p, text)
		}
	}
}

func TestLiveViewFitsEverySize(t *testing.T) {
	m, client := startMesh(t, "")
	for i := range 40 {
		_, err := m.AddCopy(t.Context(), "n1", fmt.Sprintf("service-%d", i), 9100+i, true)
		must(t, err)
	}
	m.Membership.Set("n2", core.Dead, time.Now())
	m.Events.PublishRequest(events.Request{Method: "GET", Path: "/pay/日本語", Service: "payments", Copy: "n1/payments/x", Status: 200})
	for _, size := range [][2]int{{80, 24}, {120, 40}, {40, 12}, {20, 5}, {250, 70}} {
		s := newScreen(t, client, nil, size[0], size[1])
		for range tabCount {
			lines := strings.Split(s.text(), "\n")
			for _, line := range lines {
				if w := ansi.StringWidth(line); w > max(size[0], 22+margin) {
					t.Errorf("%v: line is %d wide: %q", size, w, line)
				}
			}
			if size[1] >= 24 && len(lines) != size[1] {
				t.Errorf("%v, tab %d: %d lines", size, s.m.tab, len(lines))
			}
			s.press("G", "tab")
		}
	}
}

func TestLiveViewShowsRequestsWithoutControlCharacters(t *testing.T) {
	m, client := startMesh(t, "")
	m.Events.PublishRequest(events.Request{Method: "GET", Path: "/a\x1b]0;owned\a", Service: "payments", Copy: "n1/payments/x", Status: 502, DurationMS: 12})
	s := newScreen(t, client, nil, 120, 30)
	s.press("3")
	if raw := s.m.render(); strings.Contains(raw, "\x1b]0;") || strings.Contains(raw, "\a") {
		t.Fatal("an escape sequence from a request reached the terminal")
	}
	s.wants("✕ 502", "GET /a", "laptop-a", "12 ms")
}

func TestAddAndRemoveService(t *testing.T) {
	_, client := startMesh(t, "")
	s := newScreen(t, client, nil, 100, 30)
	s.settle(s.press("s"))
	s.wants("Add a service that already runs")
	for _, r := range "cart" {
		s.press(string(r))
	}
	s.settle(s.press("enter"))
	s.settle(s.press("enter"))
	for _, r := range "9300" {
		s.press(string(r))
	}
	for range 3 {
		s.settle(s.press("enter"))
	}
	s.wants("cart was added.")
	s.refresh()
	s.press("2")
	s.wants("cart", "127.0.0.1:9300")

	s.press("g")
	s.settle(s.press("x"))
	s.wants("Remove cart on laptop-a?")
	s.settle(s.press("enter")) // the preselected answer keeps it
	s.refresh()
	s.wants("127.0.0.1:9300")
	s.settle(s.press("x"))
	s.press("left")
	s.settle(s.press("enter"))
	s.wants("cart on laptop-a was removed.")
	s.refresh()
	if strings.Contains(s.text(), "9300") {
		t.Fatalf("copy is still there:\n%s", s.text())
	}
}

func TestInviteShowsWhoJoined(t *testing.T) {
	m, client := startMesh(t, "")
	s := newScreen(t, client, nil, 100, 30)
	s.settle(s.press("a"))
	s.wants("./mesh join --server", `.\mesh.exe join`, "Waiting for the machine")
	must(t, m.AddNode(t.Context(), core.Node{ID: "n4", Name: "laptop-d", PeerAddr: "192.168.1.14:7443"}, false))
	s.refresh()
	s.wants("laptop-d joined")
}

func TestQuit(t *testing.T) {
	_, client := startMesh(t, "")
	quits := func(cmd tea.Cmd) bool {
		if cmd == nil {
			return false
		}
		_, ok := cmd().(tea.QuitMsg)
		return ok
	}
	if !quits(newScreen(t, client, nil, 100, 30).press("q")) {
		t.Error("q does not leave a node that runs elsewhere")
	}
	s := newScreen(t, client, make(chan error), 100, 30)
	s.press("q")
	s.wants("Quit and stop laptop-a?")
	if !quits(s.send(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})) {
		t.Error("ctrl+c does not quit")
	}
}

func TestLostConnectionKeepsTheLastState(t *testing.T) {
	_, client := startMesh(t, "")
	s := newScreen(t, client, nil, 100, 30)
	s.send(snapshotMsg{err: ErrNotRunning})
	s.wants("not live, trying again", "laptop-n2")
}

func TestRunEndsWithTheNode(t *testing.T) {
	_, client := startMesh(t, "")
	exited := make(chan error, 1)
	want := errors.New("disk full")
	exited <- want
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var out bytes.Buffer
	if err := Run(ctx, Options{Client: client, In: strings.NewReader(""), Out: &out, Exited: exited}); !errors.Is(err, want) {
		t.Fatalf("got %v", err)
	}
}

func TestReportIsPlainText(t *testing.T) {
	m, client := startMesh(t, "")
	m.Membership.Set("n3", core.Dead, time.Now())
	s, err := client.Snapshot(t.Context())
	must(t, err)
	var out bytes.Buffer
	must(t, Report(&out, s, time.Now(), true))
	text := out.String()
	if strings.Contains(text, "\x1b") {
		t.Error("report has escape sequences although it is not on a terminal")
	}
	for _, want := range []string{"▲ Still answering, with laptop-n3 down", "✕ down for 0 s", "payments", "127.0.0.1:9001"} {
		if !strings.Contains(text, want) {
			t.Errorf("report lacks %q:\n%s", want, text)
		}
	}
}

func TestParseTicket(t *testing.T) {
	for command, want := range map[string]Ticket{
		`./mesh join --server 10.0.0.1:7443 --token A.B --name NEW_NAME --advertise THIS_IP`: {"10.0.0.1:7443", "A.B"},
		`.\mesh.exe join -token=A.B -server=10.0.0.1:7443`:                                   {"10.0.0.1:7443", "A.B"},
	} {
		got, err := ParseTicket(command)
		if err != nil || got != want {
			t.Errorf("%s: got %+v, %v", command, got, err)
		}
	}
	for _, command := range []string{"", "mesh join --server a:1", "--server --token"} {
		if got, err := ParseTicket(command); err == nil {
			t.Errorf("%q: got %+v", command, got)
		}
	}
}

func TestNameFromHost(t *testing.T) {
	for host, want := range map[string]string{
		"Sams-MacBook-Pro.local": "sams-macbook-pro", "DESKTOP_42": "desktop-42", "--": "", strings.Repeat("a", 80): strings.Repeat("a", 63),
	} {
		got := nameFrom(host)
		if got != want || (got != "" && core.ValidateName(got) != nil) {
			t.Errorf("%s: got %q, want %q", host, got, want)
		}
	}
}

func TestValidateHost(t *testing.T) {
	for host, ok := range map[string]bool{
		"192.168.1.10": true, "laptop.local": true, "fe80::1": true, "": false, "10.0.0.1:80": false, "0.0.0.0": false, "a b": false,
	} {
		if err := validateHost(host); (err == nil) != ok {
			t.Errorf("%q: %v", host, err)
		}
	}
}
