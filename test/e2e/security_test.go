//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"
	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/shahpriyansh04/project-mesh/internal/config"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

func timeout(t *testing.T, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(t.Context(), d)
}

// forgedCertificate imitates the certificate of node in the cluster, but is
// signed by a CA of its own.
func forgedCertificate(t *testing.T, node, cluster string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	name := pkix.Name{CommonName: node, Organization: []string{cluster}}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: name,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		DNSNames:    []string{node},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	must(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// F9: a peer without a certificate of this cluster is rejected on every call
// except Join, and Join rejects a peer without a valid token.
func TestF9PeerPortRequiresCertificate(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	m.putRule(t, chargeRule())
	target := m.Leader(t)
	st := status(t, target)
	impersonated := m.Follower(t)

	dial := func(certs ...tls.Certificate) *grpc.ClientConn {
		conn, err := grpc.NewClient(target.Config.Listen.Peer, grpc.WithTransportCredentials(credentials.NewTLS(
			&tls.Config{InsecureSkipVerify: true, Certificates: certs, MinVersion: tls.VersionTLS12})))
		must(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	anonymous := dial()
	forged := dial(forgedCertificate(t, string(impersonated.ID), st.ClusterID))

	t.Run("join without a valid token", func(t *testing.T) {
		ctx, cancel := timeout(t, 10*time.Second)
		defer cancel()
		_, err := meshv1.NewClusterServiceClient(anonymous).Join(ctx, &meshv1.JoinRequest{
			Token: "bm8.bm8", NodeId: "intruder", Name: "intruder", Version: harness.Version,
			PeerAddr: "127.0.0.1:1", GossipAddr: "127.0.0.1:2",
		})
		// Unavailable would mean that the call has not been answered at all, and
		// the calls below would prove nothing.
		if err == nil || grpcstatus.Code(err) == codes.Unavailable || grpcstatus.Code(err) == codes.DeadlineExceeded {
			t.Errorf("join without a token: %v, want a refusal by the server", err)
		}
	})

	for name, conn := range map[string]*grpc.ClientConn{"no certificate": anonymous, "forged certificate": forged} {
		for call, f := range map[string]func(context.Context) error{
			"Propose": func(ctx context.Context) error {
				_, err := meshv1.NewRaftServiceClient(conn).Propose(ctx, &meshv1.ProposeRequest{
					Command: []byte(`{"op":"delete_rule","args":{"id":"POST /payments/charge"}}`),
				})
				return err
			},
			"RequestVote": func(ctx context.Context) error {
				_, err := meshv1.NewRaftServiceClient(conn).RequestVote(ctx, &meshv1.RequestVoteRequest{
					Term: st.Term + 1000, CandidateId: string(impersonated.ID), LastLogIndex: 1 << 40, LastLogTerm: st.Term + 999,
				})
				return err
			},
			"RemoveNode": func(ctx context.Context) error {
				_, err := meshv1.NewClusterServiceClient(conn).RemoveNode(ctx, &meshv1.RemoveNodeRequest{NodeId: string(impersonated.ID)})
				return err
			},
			"Report": func(ctx context.Context) error {
				_, err := meshv1.NewTrafficServiceClient(conn).Report(ctx, &meshv1.ReportRequest{WindowSeconds: 60})
				return err
			},
			"ListRequests": func(ctx context.Context) error {
				_, err := meshv1.NewRequestLogServiceClient(conn).ListRequests(ctx, &meshv1.ListRequestsRequest{Limit: 1})
				return err
			},
			"Forward": func(ctx context.Context) error {
				stream, err := meshv1.NewForwardServiceClient(conn).Forward(ctx)
				if err != nil {
					return err
				}
				copyID := string(target.ID) + "/payments/127.0.0.1:" + fmt.Sprint(m.payments[0].Port)
				_ = stream.Send(&meshv1.ForwardRequest{Payload: &meshv1.ForwardRequest_Head{Head: &meshv1.ForwardRequestHead{
					CopyId: copyID, Method: "POST", Path: "/charge", RawQuery: "tag=intruder",
				}}}) // Recv returns the reason of a failure
				_ = stream.CloseSend()
				_, err = stream.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				return err
			},
		} {
			t.Run(name+"/"+call, func(t *testing.T) {
				ctx, cancel := timeout(t, 5*time.Second)
				defer cancel()
				if err := f(ctx); err == nil {
					t.Error("the call was accepted")
				} else if grpcstatus.Code(err) == codes.Unimplemented {
					t.Errorf("the call was let through to a missing service: %v", err)
				}
			})
		}
	}

	if got := status(t, target); got.Term >= st.Term+999 || !got.HasLeader {
		t.Errorf("the intruder changed the election: %+v, before %+v", got, st)
	}
	must(t, hasRule(t, target, chargeRule().ID()))
	m.wantExecutions(t, "tag:intruder", 0)
	if nodes, err := target.API.Nodes(t.Context()); err != nil || len(nodes) != 3 {
		t.Errorf("nodes after the attempts: %+v, %v", nodes, err)
	}
}

// The gossip and peer ports survive traffic that does not belong to the
// cluster, and a foreign memberlist cannot join.
func TestF9ForeignTrafficIsIgnored(t *testing.T) {
	t.Parallel()
	m := newMesh(t, meshOptions{})
	target := m.Nodes[0]
	var dialer net.Dialer
	garbage := [][]byte{[]byte("GET / HTTP/1.1\r\n\r\n"), bytes.Repeat([]byte{0xff}, 1200), {0}, {}, []byte(`{"node":"x"}`)}
	for _, addr := range []struct{ network, addr string }{
		{"udp", target.Config.Listen.Gossip}, {"tcp", target.Config.Listen.Gossip}, {"tcp", target.Config.Listen.Peer},
	} {
		for _, payload := range garbage {
			conn, err := dialer.DialContext(t.Context(), addr.network, addr.addr)
			must(t, err)
			_, _ = conn.Write(payload) // the node may hang up first
			_ = conn.Close()
		}
	}

	for name, key := range map[string][]byte{"without a key": nil, "with another key": bytes.Repeat([]byte("k"), 32)} {
		port, err := harness.FreePort()
		must(t, err)
		c := memberlist.DefaultLocalConfig()
		c.Name, c.BindAddr, c.BindPort, c.AdvertisePort = "intruder", "127.0.0.1", port, port
		c.SecretKey, c.Logger = key, log.New(io.Discard, "", 0)
		foreign, err := memberlist.Create(c)
		must(t, err)
		if n, err := foreign.Join([]string{target.Config.Listen.Gossip}); err == nil || n != 0 || foreign.NumMembers() != 1 {
			t.Errorf("a gossip member %s joined: %d contacted, %d members, %v", name, n, foreign.NumMembers(), err)
		}
		must(t, foreign.Shutdown())
	}

	m.WaitConverged(t)
	if nodes, err := target.API.Nodes(t.Context()); err != nil || len(nodes) != 3 {
		t.Errorf("nodes after the attempts: %+v, %v", nodes, err)
	}
	wantStatus(t, target.Send(t, charge("after")), 200)
}

// The control API refuses requests a foreign web page could cause.
func TestControlAPIRefusesForeignOrigins(t *testing.T) {
	t.Parallel()
	c := harness.NewCluster(t, harness.Options{Nodes: 1})
	api := c.Nodes[0].API
	for name, header := range map[string]http.Header{
		"foreign host":   {"Host": {"evil.example"}},
		"foreign origin": {"Origin": {"http://evil.example"}},
	} {
		_, err := api.Raw(t.Context(), "POST", "/api/v1/join-tokens", struct{}{}, header)
		if e := harness.AsAPIError(err); e == nil || e.Status/100 != 4 {
			t.Errorf("%s: got %v, want a refusal", name, err)
		}
	}
	_, err := api.Raw(t.Context(), "POST", "/api/v1/join-tokens", struct{}{},
		http.Header{"Origin": {"http://" + c.Nodes[0].Config.Listen.Control}})
	must(t, err)
}

// The fault switch exists only where the config enables it.
func TestFaultAPIIsOffByDefault(t *testing.T) {
	t.Parallel()
	c := harness.NewCluster(t, harness.Options{Nodes: 1, Configure: func(_ int, c *config.Config) { c.Faults.Enabled = false }})
	if e := harness.AsAPIError(c.Nodes[0].API.ClearFaults(t.Context())); e == nil || e.Status != 404 {
		t.Errorf("got %v, want 404", e)
	}
}

// F9: a dashboard that is reachable from other machines needs a login.
func TestF9RemoteDashboardNeedsLogin(t *testing.T) {
	t.Parallel()
	const password = "correct horse battery"
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	must(t, err)
	var control string
	n := harness.NewLooseNode(t, "remote", func(c *config.Config) {
		control = c.Listen.Control
		_, port, _ := net.SplitHostPort(control)
		c.Listen.Control = net.JoinHostPort("0.0.0.0", port)
		c.Dashboard.PasswordHash = string(hash)
	})
	_, err = n.Command(t.Context(), "init")
	must(t, err)
	must(t, n.Start())

	jar, err := cookiejar.New(nil)
	must(t, err)
	client := &http.Client{Jar: jar, Timeout: 10 * time.Second}
	call := func(method, path, body string) (int, http.Header, string) {
		req, err := http.NewRequestWithContext(t.Context(), method, "http://"+control+path, strings.NewReader(body))
		must(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return 0, nil, err.Error()
		}
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(resp.Body)
		must(t, err)
		return resp.StatusCode, resp.Header, string(raw)
	}
	harness.Eventually(t, harness.Patience, "the control API answers", func() error {
		if code, _, body := call("GET", "/api/v1/session", ""); code != 200 || !strings.Contains(body, `"login_required":true`) {
			return fmt.Errorf("%d %s", code, body)
		}
		return nil
	})
	for _, path := range []string{"/api/v1/status", "/api/v1/nodes", "/api/v1/config", "/api/v1/stream"} {
		if code, _, body := call("GET", path, ""); code != 401 {
			t.Errorf("GET %s without a login: %d %s", path, code, body)
		}
	}
	if code, _, body := call("POST", "/api/v1/join-tokens", "{}"); code != 401 {
		t.Errorf("a join token without a login: %d %s", code, body)
	}
	if code, _, _ := call("POST", "/api/v1/login", `{"password":"wrong"}`); code != 401 {
		t.Errorf("a wrong password got %d", code)
	}
	code, header, body := call("POST", "/api/v1/login", `{"password":"`+password+`"}`)
	if cookie := header.Get("Set-Cookie"); code/100 != 2 || !strings.Contains(cookie, "HttpOnly") || !strings.Contains(cookie, "SameSite=Strict") {
		t.Fatalf("login: %d %s, cookie %q", code, body, cookie)
	}
	if code, _, body := call("GET", "/api/v1/status", ""); code != 200 {
		t.Errorf("status after the login: %d %s", code, body)
	}
	if code, _, body := call("GET", "/api/v1/config", ""); code != 200 || strings.Contains(body, string(hash)) {
		t.Errorf("the config shows the password hash: %d %s", code, body)
	}
	if code, _, _ := call("POST", "/api/v1/logout", "{}"); code/100 != 2 {
		t.Errorf("logout: %d", code)
	}
	if code, _, _ := call("GET", "/api/v1/status", ""); code != 401 {
		t.Errorf("status after the logout: %d", code)
	}
}
