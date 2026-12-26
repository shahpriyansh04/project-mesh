package idempotency

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const keyPlaceholder = "{key}"

// answer is a valid reply of a check hook.
type answer struct {
	outcome string
	resp    core.SavedResponse // for OutcomeCompleted
}

func (r *Resolver) check(ctx context.Context, h core.Hook, key core.RecordKey) (answer, error) {
	// A body inside JSON can take more room than the body itself.
	limit := 2*r.opts.Config.MaxResponseBody + 64<<10
	raw, status, err := r.call(ctx, h, key.Key, nil, limit)
	if err != nil {
		return answer{}, err
	}
	if status != http.StatusOK {
		return answer{}, fmt.Errorf("check hook answered with status %d", status)
	}
	return parseAnswer(raw)
}

func parseAnswer(raw []byte) (answer, error) {
	var reply struct {
		Outcome  string `json:"outcome"`
		Response *struct {
			StatusCode  int             `json:"status_code"`
			ContentType string          `json:"content_type"`
			Body        json.RawMessage `json:"body"`
		} `json:"response"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		return answer{}, errors.New("check hook reply is not the expected JSON") // err may quote the body
	}
	switch reply.Outcome {
	case OutcomeNotDone, outcomeUnsure:
		if reply.Response != nil {
			return answer{}, fmt.Errorf("check hook reply %s contradicts its response", reply.Outcome)
		}
		return answer{outcome: reply.Outcome}, nil
	case OutcomeCompleted:
	default:
		return answer{}, errors.New("check hook reply has no valid outcome")
	}
	if reply.Response == nil || !validStatus(reply.Response.StatusCode) {
		return answer{}, errors.New("check hook reply is completed without a response with a status from 200 to 599")
	}
	contentType := reply.Response.ContentType
	if contentType == "" {
		contentType = "application/json"
	}
	body, err := decodeBody(contentType, reply.Response.Body)
	if err != nil {
		return answer{}, err
	}
	return answer{outcome: OutcomeCompleted, resp: core.SavedResponse{
		StatusCode: reply.Response.StatusCode, Header: http.Header{"Content-Type": {contentType}}, Body: body,
	}}, nil
}

// decodeBody turns the JSON value of the reply into the response body. A JSON
// content type takes the value as it is written; any other needs a string,
// whose text is the body.
func decodeBody(contentType string, raw json.RawMessage) ([]byte, error) {
	media, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, errors.New("check hook reply has a bad content_type")
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	if media == "application/json" || strings.HasSuffix(media, "+json") {
		return raw, nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err != nil {
		return nil, fmt.Errorf("check hook reply needs a string as body for content type %s", media)
	}
	return []byte(text), nil
}

func validStatus(code int) bool { return code >= 200 && code <= 599 }

// notify reports an unknown outcome. It can arrive more than once.
func (r *Resolver) notify(ctx context.Context, h core.Hook, rec core.Record) error {
	body, err := json.Marshal(struct {
		Service string `json:"service"`
		Method  string `json:"method"`
		Path    string `json:"path"`
		Key     string `json:"key"`
		Reason  string `json:"reason"`
		// Since is when the request arrived. The record keeps no time at which
		// the outcome became unknown.
		Since time.Time `json:"since"`
	}{rec.Key.Service, rec.Key.Method, rec.Key.Path, rec.Key.Key, rec.Reason, rec.CreatedAt})
	if err != nil {
		return fmt.Errorf("encode notification: %w", err)
	}
	_, status, err := r.call(ctx, h, rec.Key.Key, body, 0)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return fmt.Errorf("notify hook answered with status %d", status)
	}
	return nil
}

// call sends one hook request and returns the reply. A reply longer than limit
// is an error, unless limit is 0, which ignores the body.
func (r *Resolver) call(ctx context.Context, h core.Hook, key string, body []byte, limit int) ([]byte, int, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opts.Hooks.Timeout.Std())
	defer cancel()
	target, err := expand(h, key)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, h.Method, "/", bytes.NewReader(body))
	if err != nil {
		return nil, 0, fmt.Errorf("build hook request: %w", err)
	}
	req.URL = target
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := r.send(ctx, h, req)
	if resp != nil {
		defer func() { _ = resp.Body.Close() }() // the reply is already read
	}
	if err != nil {
		return nil, 0, err
	}
	if limit == 0 {
		return nil, resp.StatusCode, nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, int64(limit)+1))
	if err != nil {
		return nil, 0, fmt.Errorf("read hook reply: %w", err)
	}
	if len(raw) > limit {
		return nil, 0, fmt.Errorf("hook reply is longer than %d bytes", limit)
	}
	return raw, resp.StatusCode, nil
}

func (r *Resolver) send(ctx context.Context, h core.Hook, req *http.Request) (*http.Response, error) {
	if !h.IsAbsolute() {
		service, _, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
		req.URL.Path = orRoot(strings.TrimPrefix(req.URL.Path, "/"+service))
		if req.URL.RawPath != "" {
			req.URL.RawPath = orRoot(strings.TrimPrefix(req.URL.RawPath, "/"+service))
		}
		resp, _, err := r.opts.Dispatcher.Dispatch(ctx, core.DispatchRequest{Service: service, Request: req})
		if err != nil {
			return resp, fmt.Errorf("call hook: %w", err)
		}
		return resp, nil
	}
	// The rule may come from the config of another node, or the list may have
	// become shorter since the rule was made.
	allowed := config.Config{Hooks: r.opts.Hooks}
	if err := allowed.CheckHooks(core.Rule{Check: &h}); err != nil {
		return nil, err
	}
	resp, err := r.http.Do(req)
	if err != nil {
		var ue *url.Error // its text has the URL, which contains the key
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return resp, fmt.Errorf("call hook at %s: %w", req.URL.Host, err)
	}
	return resp, nil
}

func orRoot(path string) string {
	if path == "" {
		return "/"
	}
	return path
}

// expand puts the escaped key into the target of a hook. The key comes from a
// client, so it must not change where the request goes.
func expand(h core.Hook, key string) (*url.URL, error) {
	path, query, hasQuery := strings.Cut(h.Target, "?")
	authority := strings.TrimPrefix(path, "/") // for a mesh path, the service
	if h.IsAbsolute() {
		_, authority, _ = strings.Cut(path, "://")
	}
	authority, _, _ = strings.Cut(authority, "/")
	if authority == "" || strings.Contains(authority, keyPlaceholder) {
		return nil, fmt.Errorf("%w: hook target needs a fixed host or service", core.ErrInvalid)
	}
	if strings.Contains(path, keyPlaceholder) && (key == "." || key == "..") {
		return nil, fmt.Errorf("%w: this key cannot be part of a path", core.ErrInvalid)
	}
	target := strings.ReplaceAll(path, keyPlaceholder, url.PathEscape(key))
	if hasQuery {
		target += "?" + strings.ReplaceAll(query, keyPlaceholder, url.QueryEscape(key))
	}
	u, err := url.Parse(target)
	if err != nil {
		return nil, fmt.Errorf("%w: hook target cannot be parsed", core.ErrInvalid) // err has the key
	}
	return u, nil
}
