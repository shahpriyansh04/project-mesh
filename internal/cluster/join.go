package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/peer"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/events"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
	"github.com/shahpriyansh04/project-mesh/internal/identity"
	"github.com/shahpriyansh04/project-mesh/internal/rpc"
	"github.com/shahpriyansh04/project-mesh/internal/state"
)

const (
	joinTimeout = 20 * time.Second
	maxVersion  = 64
)

var hostPattern = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9_-]{0,62})(\.[A-Za-z0-9_]([A-Za-z0-9_-]{0,62}))*\.?$`)

// applicant is a checked join request.
type applicant struct {
	token identity.Token
	csr   identity.CSR
	node  core.Node
}

// handleJoin serves the Join RPC. A node that is not the leader passes the
// request on over its own authenticated connection. Such a request is worth no
// more than the original one: the leader judges the token in it all the same.
func (m *Manager) handleJoin(ctx context.Context, req *meshv1.JoinRequest) (*meshv1.JoinResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, joinTimeout)
	defer cancel()
	if _, passedOn := rpc.PeerID(ctx); passedOn {
		// The member that passed it on has counted it already.
		return m.answerJoin(ctx, req, true)
	}
	// A token that is good as far as this node knows is let through, so that
	// nobody can shut out others by failing on purpose.
	if m.joinFailures.exhausted(time.Now()) && !m.hasUsableToken(req) {
		return nil, ErrTooManyFailures
	}
	resp, err := m.answerJoin(ctx, req, false)
	if err != nil && !retryable(err) && !isContextError(err) {
		m.joinFailures.add(time.Now())
	}
	return resp, err
}

func (m *Manager) hasUsableToken(req *meshv1.JoinRequest) bool {
	t, err := identity.ParseToken(req.GetToken())
	if err != nil {
		return false
	}
	known, ok := m.opts.Store.Token(t.Hash())
	return ok && (known.UsedBy == "" && m.opts.Now().Before(known.ExpiresAt) || known.UsedBy == core.NodeID(req.GetNodeId()))
}

func (m *Manager) answerJoin(ctx context.Context, req *meshv1.JoinRequest, passedOn bool) (*meshv1.JoinResponse, error) {
	a, err := m.checkJoin(req)
	if err != nil {
		return nil, err
	}
	if !passedOn {
		if err := checkReachable(ctx, a.node); err != nil {
			return nil, err
		}
	}
	if m.isLeader() {
		return m.admit(ctx, a)
	}
	if passedOn {
		return nil, core.ErrNotLeader // passing it on again could go in circles
	}
	leader, err := m.leader()
	if err != nil {
		return nil, fmt.Errorf("pass the join request to the leader: %w", err)
	}
	resp, err := leader.Join(ctx, req)
	return resp, fromStatus(err)
}

func (m *Manager) checkJoin(req *meshv1.JoinRequest) (applicant, error) {
	if !compatible(m.opts.Version, req.GetVersion()) {
		return applicant{}, fmt.Errorf("%w: the cluster runs %s, the new node %s", ErrVersionMismatch, m.opts.Version, req.GetVersion())
	}
	token, err := identity.ParseToken(req.GetToken())
	if err != nil {
		return applicant{}, err
	}
	csr, err := identity.ParseCSR(req.GetCsrDer())
	if err != nil {
		return applicant{}, err
	}
	if csr.NodeID != core.NodeID(req.GetNodeId()) {
		return applicant{}, fmt.Errorf("%w: certificate request is for another node", core.ErrInvalid)
	}
	n := core.Node{
		ID: csr.NodeID, Name: req.GetName(), Version: req.GetVersion(),
		PeerAddr: req.GetPeerAddr(), GossipAddr: req.GetGossipAddr(),
	}
	return applicant{token, csr, n}, checkNode(n)
}

func checkNode(n core.Node) error {
	if len(n.Version) > maxVersion {
		return fmt.Errorf("%w: the version is too long", core.ErrInvalid)
	}
	if err := core.ValidateName(n.Name); err != nil {
		return err
	}
	for _, addr := range []string{n.PeerAddr, n.GossipAddr} {
		if err := checkAddr(addr); err != nil {
			return err
		}
	}
	return nil
}

// checkAddr accepts host:port that another machine could dial.
func checkAddr(addr string) error {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%w: address %q must be host:port", core.ErrInvalid, addr)
	}
	if port, err := strconv.ParseUint(p, 10, 16); err != nil || port == 0 {
		return fmt.Errorf("%w: address %q has a bad port", core.ErrInvalid, addr)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsUnspecified() || ip.IsMulticast() || ip.Equal(net.IPv4bcast) {
			return fmt.Errorf("%w: other nodes cannot reach address %q", core.ErrInvalid, addr)
		}
		return nil
	}
	if len(host) > 253 || !hostPattern.MatchString(host) {
		return fmt.Errorf("%w: address %q has a bad host", core.ErrInvalid, addr)
	}
	return nil
}

// checkReachable catches the most common mistake: a node on another machine
// that advertises its loopback address.
func checkReachable(ctx context.Context, n core.Node) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil
	}
	from, ok := p.Addr.(*net.TCPAddr)
	if !ok || from.IP.IsLoopback() {
		return nil
	}
	for _, addr := range []string{n.PeerAddr, n.GossipAddr} {
		host, _, _ := net.SplitHostPort(addr) // checked before
		if ip := net.ParseIP(host); strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback()) {
			return fmt.Errorf("%w: other machines cannot reach %q; set node.advertise to this machine's address, probably %s",
				core.ErrInvalid, addr, from.IP)
		}
	}
	return nil
}

// admit registers the applicant. Every step may be repeated, so a node whose
// reply got lost simply asks again.
func (m *Manager) admit(ctx context.Context, a applicant) (*meshv1.JoinResponse, error) {
	if err := m.opts.Raft.Barrier(ctx); err != nil {
		return nil, fmt.Errorf("join: %w", err)
	}
	// Anyone can ask. Without a good token nobody gets to write to the log, to
	// hold up other changes or to learn which names exist.
	if err := verdictError(m.judge(a)); err != nil {
		return nil, err
	}
	// Held to the end, lest the autopilot takes the node for a half-finished join.
	if err := m.config.acquire(ctx); err != nil {
		return nil, err
	}
	defer m.config.release()
	c, ok := m.opts.Store.Cluster()
	if !ok {
		return nil, fmt.Errorf("%w: the cluster is still being created", core.ErrNoLeader)
	}
	if m.opts.Store.Removed(a.node.ID) {
		return nil, ErrNodeRemoved
	}
	// Before the token is used up: it should survive a typing error.
	for _, n := range m.opts.Store.Nodes() {
		if n.Name == a.node.Name && n.ID != a.node.ID {
			return nil, fmt.Errorf("%w: %s", ErrNameTaken, a.node.Name)
		}
	}
	verdict, err := m.client.ConsumeToken(ctx, a.token.Hash(), a.node.ID, a.csr.KeyHash)
	if err != nil {
		return nil, fmt.Errorf("join: %w", err)
	}
	if err := verdictError(verdict); err != nil {
		return nil, err
	}
	now := m.opts.Now().UTC()
	cert, err := identity.Cluster(c).Sign(a.csr, now)
	if err != nil {
		return nil, fmt.Errorf("join: %w", err)
	}
	a.node.JoinedAt = now
	if err := m.client.UpsertNode(ctx, a.node); err != nil {
		return nil, fmt.Errorf("join: %w", err)
	}
	if err := m.opts.Raft.AddNonvoter(ctx, a.node.ID, a.node.PeerAddr); err != nil {
		return nil, fmt.Errorf("join: add to Raft: %w", err)
	}
	m.opts.Events.Publish(events.TypeCluster, fmt.Sprintf("node %s joined", a.node.Name))
	return &meshv1.JoinResponse{
		CertificateDer: cert, CaCertificateDer: c.CACertDER, GossipKey: c.GossipKey, ClusterId: c.ID,
		Peers: m.peersFor(a.node.ID),
	}, nil
}

// judge predicts the verdict on the token from the local state. The one that
// counts is given when the token is consumed.
func (m *Manager) judge(a applicant) state.TokenVerdict {
	t, ok := m.opts.Store.Token(a.token.Hash())
	switch {
	case !ok:
		return state.TokenUnknown
	case t.UsedBy == a.node.ID && t.KeyHash == a.csr.KeyHash:
		return state.TokenAccepted
	case t.UsedBy != "":
		return state.TokenUsed
	case !m.opts.Now().Before(t.ExpiresAt):
		return state.TokenExpired
	default:
		return state.TokenAccepted
	}
}

func verdictError(v state.TokenVerdict) error {
	switch v {
	case state.TokenAccepted:
		return nil
	case state.TokenExpired:
		return ErrTokenExpired
	case state.TokenUsed:
		return ErrTokenUsed
	case state.TokenUnknown:
		return ErrTokenUnknown
	default:
		return fmt.Errorf("unexpected token verdict %q", v)
	}
}

// peersFor lists the other nodes, this one first: it is the leader, from which
// the new node gets the log.
func (m *Manager) peersFor(id core.NodeID) []*meshv1.Peer {
	var self, others []*meshv1.Peer
	for _, n := range m.opts.Store.Nodes() {
		p := &meshv1.Peer{Id: string(n.ID), PeerAddr: n.PeerAddr, GossipAddr: n.GossipAddr}
		switch n.ID {
		case id:
		case m.opts.Self:
			self = append(self, p)
		default:
			others = append(others, p)
		}
	}
	return append(self, others...)
}

// compatible reports whether two versions share major and minor. Versions of
// another form, such as "dev", must be equal.
func compatible(a, b string) bool {
	x, okX := majorMinor(a)
	y, okY := majorMinor(b)
	if !okX || !okY {
		return a == b
	}
	return x == y
}

func majorMinor(v string) (string, bool) {
	parts := strings.SplitN(strings.TrimPrefix(v, "v"), ".", 3)
	if len(parts) < 2 {
		return "", false
	}
	for _, p := range parts[:2] {
		if _, err := strconv.ParseUint(p, 10, 32); err != nil {
			return "", false
		}
	}
	return parts[0] + "." + parts[1], true
}

// JoinParams describes a node that wants to join.
type JoinParams struct {
	Addr    string // peer address of any member
	Token   string
	Pending identity.Pending
	Name    string
	Version string
	// PeerAddr and GossipAddr are the addresses the others will use.
	PeerAddr   string
	GossipAddr string
}

// RequestJoin asks a member to admit this node and returns the identity to
// save. The error wraps one of this package's errors, identity.ErrWrongCA,
// rpc.ErrUnreachable or core.ErrInvalid where that is the reason. It may be
// called again with the same parameters, whatever the error was.
func RequestJoin(ctx context.Context, p JoinParams) (identity.Identity, error) {
	fail := func(err error) (identity.Identity, error) {
		return identity.Identity{}, fmt.Errorf("join the cluster: %w", err)
	}
	token, err := identity.ParseToken(p.Token)
	if err != nil {
		return fail(err)
	}
	if err := checkNode(core.Node{Name: p.Name, PeerAddr: p.PeerAddr, GossipAddr: p.GossipAddr}); err != nil {
		return fail(err)
	}
	csr, err := p.Pending.CSR()
	if err != nil {
		return fail(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*joinTimeout)
	defer cancel()
	conn, err := rpc.DialJoin(ctx, p.Addr, token)
	if err != nil {
		return fail(err)
	}
	defer conn.Close() //nolint:errcheck // nothing is lost once the call has ended
	resp, err := joinUntilAnswered(ctx, meshv1.NewClusterServiceClient(conn), &meshv1.JoinRequest{
		Token: token.Encode(), NodeId: string(p.Pending.NodeID), Name: p.Name, Version: p.Version,
		PeerAddr: p.PeerAddr, GossipAddr: p.GossipAddr, CsrDer: csr,
	})
	if err != nil {
		return fail(err)
	}
	if err := token.CheckCA(resp.GetCaCertificateDer()); err != nil {
		return fail(err)
	}
	id := identity.Identity{
		NodeID: p.Pending.NodeID, Name: p.Name, ClusterID: resp.GetClusterId(),
		CertDER: resp.GetCertificateDer(), KeyDER: p.Pending.KeyDER,
		CACertDER: resp.GetCaCertificateDer(), GossipKey: resp.GetGossipKey(),
	}
	for _, peer := range resp.GetPeers() {
		id.Seeds = append(id.Seeds, identity.Peer{
			ID: core.NodeID(peer.GetId()), PeerAddr: peer.GetPeerAddr(), GossipAddr: peer.GetGossipAddr(),
		})
	}
	if err := id.Validate(); err != nil {
		return fail(fmt.Errorf("unusable reply: %w", err))
	}
	return id, nil
}

// joinUntilAnswered repeats the request while the cluster elects a leader.
func joinUntilAnswered(ctx context.Context, c meshv1.ClusterServiceClient, req *meshv1.JoinRequest) (*meshv1.JoinResponse, error) {
	var last error
	for {
		resp, err := c.Join(ctx, req)
		if err == nil {
			return resp, nil
		}
		err = fromStatus(err)
		if ctx.Err() != nil && last != nil {
			return nil, errors.Join(ctx.Err(), last)
		}
		if !retryable(err) {
			return nil, err
		}
		last = err
		if sleep(ctx, 300*time.Millisecond) != nil {
			return nil, errors.Join(ctx.Err(), last)
		}
	}
}
