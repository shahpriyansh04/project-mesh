package identity

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

const tokenSecretSize = 32

// ErrWrongCA means a server presented another CA than the join token names.
var ErrWrongCA = errors.New("server does not belong to the cluster that issued the join token")

// Token is a join token: a secret plus the hash of the CA certificate, with
// which the new node recognizes the cluster before it reveals the secret.
type Token struct {
	secret [tokenSecretSize]byte
	caHash [sha256.Size]byte
}

// NewToken creates a token for the cluster with the given CA certificate.
func NewToken(caCertDER []byte) Token {
	t := Token{caHash: sha256.Sum256(caCertDER)}
	_, _ = rand.Read(t.secret[:]) // aborts the process on failure
	return t
}

// ParseToken reads the form that Encode writes.
func ParseToken(s string) (Token, error) {
	var t Token
	secret, pin, _ := strings.Cut(strings.TrimSpace(s), ".")
	enc := base64.RawURLEncoding.Strict()
	a, errA := enc.DecodeString(secret)
	b, errB := enc.DecodeString(pin)
	// The input is a secret: do not repeat it in the error.
	if errA != nil || errB != nil || len(a) != len(t.secret) || len(b) != len(t.caHash) {
		return Token{}, fmt.Errorf("%w: malformed join token; copy the whole token", core.ErrInvalid)
	}
	copy(t.secret[:], a)
	copy(t.caHash[:], b)
	return t, nil
}

// Encode returns the token as text. It is a secret.
func (t Token) Encode() string {
	return base64.RawURLEncoding.EncodeToString(t.secret[:]) + "." + base64.RawURLEncoding.EncodeToString(t.caHash[:])
}

// String keeps the secret out of logs.
func (t Token) String() string { return "join token (hidden)" }

// GoString keeps the secret out of logs.
func (t Token) GoString() string { return t.String() }

// Hash returns the form in which the cluster stores the secret.
func (t Token) Hash() string {
	sum := sha256.Sum256(t.secret[:])
	return hex.EncodeToString(sum[:])
}

// CheckCA returns ErrWrongCA unless the token was issued for this CA.
func (t Token) CheckCA(caCertDER []byte) error {
	if sha256.Sum256(caCertDER) != t.caHash {
		return ErrWrongCA
	}
	return nil
}
