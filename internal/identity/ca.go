// Package identity creates and checks who is who in a cluster: the cluster CA,
// node certificates, join tokens and the identity file a node keeps on disk.
package identity

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const (
	gossipKeySize = 32
	// Certificates are not rotated, so they outlive any plausible cluster.
	caLifetime   = 20 * 365 * 24 * time.Hour
	nodeLifetime = 10 * 365 * 24 * time.Hour
	// clockSkew backdates certificates for machines whose clocks disagree.
	clockSkew = 24 * time.Hour
)

var nodeIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// Cluster holds the secrets that every member shares. Its fields match
// state.Cluster.
type Cluster struct {
	ID        string
	CACertDER []byte
	CAKeyDER  []byte // PKCS #8; secret
	GossipKey []byte // 32 bytes; secret
}

// randomHex cannot fail: crypto/rand.Read aborts the process instead.
func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// NewNodeID returns a random node ID.
func NewNodeID() core.NodeID { return core.NodeID(randomHex(16)) }

// ValidateNodeID checks that id has the form NewNodeID produces.
func ValidateNodeID(id core.NodeID) error {
	if !nodeIDPattern.MatchString(string(id)) {
		return fmt.Errorf("%w: malformed node ID %q", core.ErrInvalid, id)
	}
	return nil
}

// NewCluster creates the identity of a new cluster.
func NewCluster(now time.Time) (Cluster, error) {
	c := Cluster{ID: randomHex(16), GossipKey: make([]byte, gossipKeySize)}
	_, _ = rand.Read(c.GossipKey) // aborts the process on failure
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return Cluster{}, fmt.Errorf("create CA key: %w", err)
	}
	serial, err := newSerial()
	if err != nil {
		return Cluster{}, err
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "Project Mesh CA", Organization: []string{c.ID}},
		NotBefore:             now.Add(-clockSkew),
		NotAfter:              now.Add(caLifetime),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	c.CACertDER, err = x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return Cluster{}, fmt.Errorf("create CA certificate: %w", err)
	}
	if c.CAKeyDER, err = x509.MarshalPKCS8PrivateKey(key); err != nil {
		return Cluster{}, fmt.Errorf("encode CA key: %w", err)
	}
	return c, nil
}

func newSerial() (*big.Int, error) {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, fmt.Errorf("create serial number: %w", err)
	}
	return n, nil
}

// NewKey creates a node's private key as PKCS #8 DER.
func NewKey() ([]byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("create node key: %w", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("encode node key: %w", err)
	}
	return der, nil
}

func parseKey(der []byte) (*ecdsa.PrivateKey, error) {
	key, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, fmt.Errorf("parse private key: %w", err)
	}
	ec, ok := key.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("parse private key: not an ECDSA key")
	}
	return ec, nil
}

// NewCSR creates a signing request for id with the private key keyDER.
func NewCSR(id core.NodeID, keyDER []byte) ([]byte, error) {
	key, err := parseKey(keyDER)
	if err != nil {
		return nil, err
	}
	der, err := x509.CreateCertificateRequest(rand.Reader,
		&x509.CertificateRequest{Subject: pkix.Name{CommonName: string(id)}}, key)
	if err != nil {
		return nil, fmt.Errorf("create certificate request: %w", err)
	}
	return der, nil
}

// CSR is a checked signing request.
type CSR struct {
	NodeID core.NodeID
	// KeyHash identifies the public key: hex SHA-256 of its PKIX encoding.
	KeyHash string

	publicKey any
}

// ParseCSR checks that der is signed with its own key and names a valid node ID.
func ParseCSR(der []byte) (CSR, error) {
	req, err := x509.ParseCertificateRequest(der)
	if err != nil {
		return CSR{}, fmt.Errorf("%w: certificate request: %w", core.ErrInvalid, err)
	}
	if err := req.CheckSignature(); err != nil {
		return CSR{}, fmt.Errorf("%w: certificate request signature: %w", core.ErrInvalid, err)
	}
	pub, ok := req.PublicKey.(*ecdsa.PublicKey)
	if !ok || pub.Curve != elliptic.P256() {
		return CSR{}, fmt.Errorf("%w: certificate request must use an ECDSA P-256 key", core.ErrInvalid)
	}
	id := core.NodeID(req.Subject.CommonName)
	if err := ValidateNodeID(id); err != nil {
		return CSR{}, err
	}
	sum := sha256.Sum256(req.RawSubjectPublicKeyInfo)
	return CSR{NodeID: id, KeyHash: hex.EncodeToString(sum[:]), publicKey: pub}, nil
}

// Sign issues a node certificate. The node ID is also its DNS name, so a
// client can demand a certain node through the ordinary server name check.
func (c Cluster) Sign(req CSR, now time.Time) ([]byte, error) {
	ca, err := x509.ParseCertificate(c.CACertDER)
	if err != nil {
		return nil, fmt.Errorf("parse CA certificate: %w", err)
	}
	key, err := parseKey(c.CAKeyDER)
	if err != nil {
		return nil, fmt.Errorf("CA key: %w", err)
	}
	serial, err := newSerial()
	if err != nil {
		return nil, err
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: string(req.NodeID), Organization: []string{c.ID}},
		DNSNames:              []string{string(req.NodeID)},
		NotBefore:             now.Add(-clockSkew),
		NotAfter:              now.Add(nodeLifetime),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}, ca, req.publicKey, key)
	if err != nil {
		return nil, fmt.Errorf("sign certificate of node %s: %w", req.NodeID, err)
	}
	return der, nil
}
