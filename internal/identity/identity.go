package identity

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const (
	identityFile = "identity.json"
	pendingFile  = "join-pending.json"
)

// Peer is another node as known at join time.
type Peer struct {
	ID         core.NodeID `json:"id"`
	PeerAddr   string      `json:"peer_addr"`
	GossipAddr string      `json:"gossip_addr"`
}

// Identity is everything a node needs to prove who it is and to find its
// cluster again after a restart. It holds secrets.
type Identity struct {
	NodeID    core.NodeID `json:"node_id"`
	Name      string      `json:"name"`
	ClusterID string      `json:"cluster_id"`
	CertDER   []byte      `json:"cert_der"`
	KeyDER    []byte      `json:"key_der"` // PKCS #8; secret
	CACertDER []byte      `json:"ca_cert_der"`
	GossipKey []byte      `json:"gossip_key"` // secret
	// Seeds are the peers named in the join reply. The first is the leader at
	// that time. Empty for the first node of a cluster.
	Seeds []Peer `json:"seeds,omitempty"`
}

// Issue creates the identity of a node with direct access to the cluster's
// secrets. The first node of a cluster admits itself this way.
func (c Cluster) Issue(p Pending, name string, now time.Time) (Identity, error) {
	der, err := p.CSR()
	if err != nil {
		return Identity{}, err
	}
	csr, err := ParseCSR(der)
	if err != nil {
		return Identity{}, err
	}
	cert, err := c.Sign(csr, now)
	if err != nil {
		return Identity{}, err
	}
	return Identity{
		NodeID: p.NodeID, Name: name, ClusterID: c.ID,
		CertDER: cert, KeyDER: p.KeyDER, CACertDER: c.CACertDER, GossipKey: c.GossipKey,
	}, nil
}

// Validate checks that the parts belong together.
func (id Identity) Validate() error {
	if len(id.GossipKey) != gossipKeySize {
		return fmt.Errorf("%w: gossip key must have %d bytes", core.ErrInvalid, gossipKeySize)
	}
	key, err := parseKey(id.KeyDER)
	if err != nil {
		return fmt.Errorf("%w: %w", core.ErrInvalid, err)
	}
	cert, err := x509.ParseCertificate(id.CertDER)
	if err != nil {
		return fmt.Errorf("%w: node certificate: %w", core.ErrInvalid, err)
	}
	if !key.PublicKey.Equal(cert.PublicKey) {
		return fmt.Errorf("%w: node certificate is for another key", core.ErrInvalid)
	}
	pool, err := id.CAPool()
	if err != nil {
		return err
	}
	if _, err := cert.Verify(x509.VerifyOptions{Roots: pool, DNSName: string(id.NodeID)}); err != nil {
		return fmt.Errorf("%w: node certificate: %w", core.ErrInvalid, err)
	}
	return CheckSubject(cert, id.NodeID, id.ClusterID)
}

// CheckSubject checks that a verified certificate names node and cluster.
func CheckSubject(cert *x509.Certificate, node core.NodeID, clusterID string) error {
	s := cert.Subject
	if s.CommonName != string(node) || len(s.Organization) != 1 || s.Organization[0] != clusterID {
		return fmt.Errorf("%w: certificate names node %q of cluster %q", core.ErrInvalid, s.CommonName, s.Organization)
	}
	return nil
}

// TLSCertificate returns the node's certificate. The chain includes the CA so
// that a joining node can compare it with its token.
func (id Identity) TLSCertificate() (tls.Certificate, error) {
	key, err := parseKey(id.KeyDER)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{id.CertDER, id.CACertDER}, PrivateKey: key}, nil
}

// CAPool returns a pool that holds the cluster CA only.
func (id Identity) CAPool() (*x509.CertPool, error) {
	ca, err := x509.ParseCertificate(id.CACertDER)
	if err != nil {
		return nil, fmt.Errorf("%w: CA certificate: %w", core.ErrInvalid, err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return pool, nil
}

// Save stores id in dataDir and forgets the pending join, if any.
func Save(dataDir string, id Identity) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("save identity: %w", err)
	}
	if err := writePrivate(dataDir, identityFile, id); err != nil {
		return err
	}
	return DiscardPending(dataDir)
}

// Load reads the identity from dataDir. The error wraps fs.ErrNotExist when
// the node has not joined a cluster yet.
func Load(dataDir string) (Identity, error) {
	var id Identity
	if err := readPrivate(dataDir, identityFile, &id); err != nil {
		return Identity{}, err
	}
	if err := id.Validate(); err != nil {
		return Identity{}, fmt.Errorf("%s: %w", filepath.Join(dataDir, identityFile), err)
	}
	return id, nil
}

// Pending is the node ID and key of a node that has not finished joining. It
// is stored first, so that a join whose reply was lost can be repeated.
type Pending struct {
	NodeID core.NodeID `json:"node_id"`
	KeyDER []byte      `json:"key_der"` // PKCS #8; secret
}

// NewPending creates a new key and with it a new node ID.
func NewPending() (Pending, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return Pending{}, fmt.Errorf("create node key: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return Pending{}, fmt.Errorf("encode node key: %w", err)
	}
	id, err := nodeID(&key.PublicKey)
	return Pending{NodeID: id, KeyDER: der}, err
}

// LoadOrCreatePending returns the stored pending join of dataDir or starts one.
func LoadOrCreatePending(dataDir string) (Pending, error) {
	var p Pending
	err := readPrivate(dataDir, pendingFile, &p)
	if err == nil {
		if _, err := parseKey(p.KeyDER); err != nil {
			return Pending{}, fmt.Errorf("%s: %w", filepath.Join(dataDir, pendingFile), err)
		}
		return p, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return Pending{}, err
	}
	if p, err = NewPending(); err != nil {
		return Pending{}, err
	}
	return p, writePrivate(dataDir, pendingFile, p)
}

// DiscardPending forgets a pending join, so that the next one uses a new ID.
func DiscardPending(dataDir string) error {
	if err := os.Remove(filepath.Join(dataDir, pendingFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("discard pending join: %w", err)
	}
	return nil
}

func readPrivate(dir, name string, out any) error {
	path := filepath.Join(dir, name)
	raw, err := os.ReadFile(path) //nolint:gosec // the operator chooses the data directory
	if err != nil {
		return fmt.Errorf("read identity: %w", err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return nil
}

// writePrivate replaces the file atomically. os.CreateTemp gives it mode 0600.
func writePrivate(dir, name string, v any) (err error) {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", name, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}
	tmp, err := os.CreateTemp(dir, name+".tmp-*")
	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	defer func() {
		if err != nil {
			_ = os.Remove(tmp.Name()) // best effort: the write error matters more
		}
	}()
	_, err = tmp.Write(raw)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), filepath.Join(dir, name))
	}
	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}
