package control

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const (
	sessionTTL           = 12 * time.Hour
	maxSessions          = 256
	maxConcurrentHashing = 2
)

// guard refuses requests that a foreign web page could have caused and sets
// the security headers of every answer.
func (s *Server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; "+
			"img-src 'self' data:; font-src 'self'; connect-src 'self'; base-uri 'none'; "+
			"form-action 'self'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cross-Origin-Opener-Policy", "same-origin")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		h.Set("Permissions-Policy", "camera=(), geolocation=(), microphone=()")
		if !s.hostAllowed(r.Host) {
			s.writeError(w, r, &apiError{http.StatusForbidden, "forbidden_host",
				"this node does not answer to that host name; use its listen address or its advertised address"})
			return
		}
		if needsOrigin(r) && !sameOrigin(r) {
			s.writeError(w, r, &apiError{http.StatusForbidden, "forbidden_origin", "calls from another site are refused"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) hostAllowed(hostport string) bool {
	host := bareHost(hostport)
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return sameHost(host, bareHost(s.opts.Listen)) || sameHost(host, s.opts.Advertise)
}

func bareHost(hostport string) string {
	if host, _, err := net.SplitHostPort(hostport); err == nil {
		return host
	}
	return strings.TrimSuffix(strings.TrimPrefix(hostport, "["), "]")
}

func sameHost(host, allowed string) bool {
	if a, b := net.ParseIP(host), net.ParseIP(allowed); a != nil && b != nil {
		return a.Equal(b) && !a.IsUnspecified()
	}
	return host != "" && strings.EqualFold(host, allowed)
}

func needsOrigin(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return r.Header.Get("Upgrade") != ""
	}
	return true
}

// sameOrigin accepts requests without an Origin: they do not come from a
// browser page, because browsers always send one with these requests.
func sameOrigin(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "", "same-origin", "none":
	default:
		return false
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && strings.EqualFold(u.Host, r.Host)
}

type sessionKey struct{}

// private requires a session where the node needs a login.
func (s *Server) private(next apiFunc) apiFunc {
	if !s.loginRequired {
		return next
	}
	return s.loggedIn(next)
}

// decision requires a session whenever a password is set. Without one, any
// program on this machine can decide.
func (s *Server) decision(next apiFunc) apiFunc {
	if !s.passwordSet() {
		return next
	}
	return s.loggedIn(next)
}

func (s *Server) passwordSet() bool { return s.opts.PasswordHash != "" }

func (s *Server) loggedIn(next apiFunc) apiFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		se := s.currentSession(r)
		if se == nil {
			return &apiError{http.StatusUnauthorized, "login_required", "log in first"}
		}
		return next(w, r.WithContext(context.WithValue(r.Context(), sessionKey{}, se)))
	}
}

func (s *Server) currentSession(r *http.Request) *session {
	c, err := r.Cookie(s.cookieName)
	if err != nil {
		return nil
	}
	return s.sessions.get(c.Value)
}

func (s *Server) session(w http.ResponseWriter, r *http.Request) error {
	loggedIn := s.currentSession(r) != nil
	return writeJSON(w, http.StatusOK, struct {
		LoginRequired      bool `json:"login_required"`
		Authenticated      bool `json:"authenticated"`
		DecisionsNeedLogin bool `json:"decisions_need_login"`
		LoggedIn           bool `json:"logged_in"`
	}{s.loginRequired, !s.loginRequired || loggedIn, !s.loginRequired && s.passwordSet(), loggedIn})
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Password string `json:"password"`
	}
	if err := readJSON(w, r, bodyLimit, &in); err != nil {
		return err
	}
	if !s.passwordSet() {
		return noContent(w)
	}
	client := clientKey(r.RemoteAddr)
	if wait := s.limiter.take(client); wait > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(int(wait/time.Second)+1))
		return &apiError{http.StatusTooManyRequests, "too_many_attempts", "too many attempts; wait a moment and try again"}
	}
	ok, err := s.checkPassword(r.Context(), in.Password)
	if err != nil {
		return err
	}
	if !ok {
		return &apiError{http.StatusUnauthorized, "wrong_password", "wrong password"}
	}
	s.limiter.forget(client)
	http.SetCookie(w, s.cookie(r, s.sessions.create(), int(sessionTTL/time.Second)))
	return noContent(w)
}

func (s *Server) checkPassword(ctx context.Context, password string) (bool, error) {
	select {
	case s.hashing <- struct{}{}:
		defer func() { <-s.hashing }()
	case <-ctx.Done():
		return false, fmt.Errorf("check password: %w", ctx.Err())
	}
	err := bcrypt.CompareHashAndPassword([]byte(s.opts.PasswordHash), []byte(password))
	if err == nil || errors.Is(err, bcrypt.ErrMismatchedHashAndPassword) {
		return err == nil, nil
	}
	return false, fmt.Errorf("check password: %w", err)
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) error {
	if c, err := r.Cookie(s.cookieName); err == nil {
		s.sessions.end(c.Value)
	}
	http.SetCookie(w, s.cookie(r, "", -1))
	return noContent(w)
}

func (s *Server) cookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{ //nolint:gosec // Secure would lose the cookie on plain HTTP, which is how the node serves
		Name: s.cookieName, Value: value, Path: "/", MaxAge: maxAge,
		HttpOnly: true, SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil,
	}
}

// session is a login. done is closed when it ends before it expires.
type session struct {
	expires time.Time
	done    chan struct{}
}

// sessions keeps logins in memory, keyed by the hash of their token, so a
// restart ends them. Hashing also makes lookups independent of the secret.
type sessions struct {
	now func() time.Time

	mu   sync.Mutex
	byID map[[sha256.Size]byte]*session
}

func newSessions(now func() time.Time) *sessions {
	return &sessions{now: now, byID: map[[sha256.Size]byte]*session{}}
}

func (s *sessions) create() string {
	raw := make([]byte, 32)
	_, _ = rand.Read(raw) // never fails, see crypto/rand
	token := base64.RawURLEncoding.EncodeToString(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.makeRoomLocked()
	s.byID[sha256.Sum256([]byte(token))] = &session{expires: s.now().Add(sessionTTL), done: make(chan struct{})}
	return token
}

// makeRoomLocked drops expired sessions, and the oldest one if none is.
func (s *sessions) makeRoomLocked() {
	if len(s.byID) < maxSessions {
		return
	}
	var oldest [sha256.Size]byte
	var oldestExpiry time.Time
	for id, se := range s.byID {
		if !s.now().Before(se.expires) {
			s.endLocked(id)
		} else if oldestExpiry.IsZero() || se.expires.Before(oldestExpiry) {
			oldest, oldestExpiry = id, se.expires
		}
	}
	if len(s.byID) >= maxSessions {
		s.endLocked(oldest)
	}
}

func (s *sessions) get(token string) *session {
	id := sha256.Sum256([]byte(token))
	s.mu.Lock()
	defer s.mu.Unlock()
	se, ok := s.byID[id]
	if !ok {
		return nil
	}
	if !s.now().Before(se.expires) {
		s.endLocked(id)
		return nil
	}
	return se
}

func (s *sessions) end(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endLocked(sha256.Sum256([]byte(token)))
}

func (s *sessions) endLocked(id [sha256.Size]byte) {
	if se, ok := s.byID[id]; ok {
		close(se.done)
		delete(s.byID, id)
	}
}
