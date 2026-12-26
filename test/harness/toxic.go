package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	toxiproxy "github.com/Shopify/toxiproxy/v2"
	"github.com/rs/zerolog"

	"github.com/shahpriyansh04/project-mesh/internal/config"
)

// ToxicProxy is a Toxiproxy TCP proxy in front of a test service. Register its
// Entry instead of the service's own to put faults on the last hop.
type ToxicProxy struct {
	Port    int
	service *Service
	proxy   *toxiproxy.Proxy
}

// NewToxicProxy starts a proxy in front of s and stops it with the test.
func NewToxicProxy(tb TB, s *Service) *ToxicProxy {
	tb.Helper()
	port := mustPort(tb)
	server := toxiproxy.NewServer(toxiproxy.NewMetricsContainer(nil), zerolog.Nop())
	p := &ToxicProxy{
		Port: port, service: s,
		proxy: toxiproxy.NewProxy(server, s.Copy, loopback(port), loopback(s.Port)),
	}
	if err := retryInUse(p.proxy.Start); err != nil {
		tb.Fatalf("start toxiproxy for %s: %v", s.Copy, err)
	}
	tb.Cleanup(p.proxy.Stop)
	return p
}

// Entry returns the proxied copy as a services entry of a node's config file.
func (p *ToxicProxy) Entry() config.Service {
	e := p.service.Entry()
	e.Port = p.Port
	return e
}

// Delay adds latency in the direction of the service and back.
func (p *ToxicProxy) Delay(latency, jitter time.Duration) error {
	attrs := map[string]any{"latency": latency.Milliseconds(), "jitter": jitter.Milliseconds()}
	if err := p.add("latency", "upstream", attrs); err != nil {
		return err
	}
	return p.add("latency", "downstream", attrs)
}

// ResetResponses resets connections instead of delivering a response, so the
// service has seen the request but the mesh does not learn what happened.
func (p *ToxicProxy) ResetResponses() error {
	return p.add("reset_peer", "downstream", map[string]any{"timeout": 0})
}

// SwallowResponses keeps connections open without delivering any response.
func (p *ToxicProxy) SwallowResponses() error {
	return p.add("timeout", "downstream", map[string]any{"timeout": 0})
}

func (p *ToxicProxy) add(kind, direction string, attrs map[string]any) error {
	raw, err := json.Marshal(map[string]any{"type": kind, "stream": direction, "attributes": attrs})
	if err != nil {
		return fmt.Errorf("encode toxic: %w", err)
	}
	if _, err := p.proxy.Toxics.AddToxicJson(strings.NewReader(string(raw))); err != nil {
		return fmt.Errorf("add %s toxic: %w", kind, err)
	}
	return nil
}

// Clear removes all toxics.
func (p *ToxicProxy) Clear(ctx context.Context) { p.proxy.Toxics.ResetToxics(ctx) }
