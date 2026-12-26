package identity

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
)

func newIdentity(t *testing.T, c Cluster) Identity {
	t.Helper()
	p, err := LoadOrCreatePending(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	der, err := NewCSR(p.NodeID, p.KeyDER)
	if err != nil {
		t.Fatal(err)
	}
	csr, err := ParseCSR(der)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := c.Sign(csr, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return First(c, p, "a", cert)
}

func newCluster(t *testing.T) Cluster {
	t.Helper()
	c, err := NewCluster(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSaveLoad(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if _, err := Load(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("load before join: %v", err)
	}
	want := newIdentity(t, newCluster(t))
	want.Seeds = []Peer{{ID: NewNodeID(), PeerAddr: "10.0.0.1:7443", GossipAddr: "10.0.0.1:7946"}}
	if _, err := LoadOrCreatePending(dir); err != nil {
		t.Fatal(err)
	}
	for range 2 { // replacing an existing file must work as well
		if err := Save(dir, want); err != nil {
			t.Fatal(err)
		}
	}
	got, err := Load(dir)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Load = %+v, %v", got, err)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 {
		t.Fatalf("files = %v, %v; want only the identity", files, err)
	}
	if info, _ := files[0].Info(); runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("mode = %v", info.Mode())
	}
}

func TestPendingSurvivesUntilSaved(t *testing.T) {
	dir := t.TempDir()
	a, err := LoadOrCreatePending(dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := LoadOrCreatePending(dir)
	if err != nil || !reflect.DeepEqual(a, b) {
		t.Fatalf("second call returned another identity (%v)", err)
	}
	if err := DiscardPending(dir); err != nil {
		t.Fatal(err)
	}
	if c, err := LoadOrCreatePending(dir); err != nil || c.NodeID == a.NodeID {
		t.Fatalf("ID reused after discard (%v)", err)
	}
}

func TestValidateRejectsMixedIdentities(t *testing.T) {
	c := newCluster(t)
	good, other, foreign := newIdentity(t, c), newIdentity(t, c), newIdentity(t, newCluster(t))
	tests := map[string]func(*Identity){
		"key of another node": func(id *Identity) { id.KeyDER = other.KeyDER },
		"foreign CA":          func(id *Identity) { id.CACertDER = foreign.CACertDER },
		"other node ID":       func(id *Identity) { id.NodeID = other.NodeID },
		"other cluster ID":    func(id *Identity) { id.ClusterID = "x" },
		"short gossip key":    func(id *Identity) { id.GossipKey = id.GossipKey[:16] },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			id := good
			change(&id)
			if err := id.Validate(); !errors.Is(err, core.ErrInvalid) {
				t.Errorf("err = %v", err)
			}
		})
	}
	if err := good.Validate(); err != nil {
		t.Error(err)
	}
}

func TestToken(t *testing.T) {
	ca := []byte("ca certificate")
	tok := NewToken(ca)
	got, err := ParseToken(" " + tok.Encode() + "\n")
	if err != nil || got != tok || got.Hash() != tok.Hash() {
		t.Fatalf("round trip failed: %v", err)
	}
	if err := got.CheckCA(ca); err != nil {
		t.Error(err)
	}
	if err := got.CheckCA([]byte("another")); !errors.Is(err, ErrWrongCA) {
		t.Errorf("wrong CA: %v", err)
	}
	secret, pin, _ := strings.Cut(tok.Encode(), ".")
	for _, bad := range []string{"", ".", secret, secret + ".", "." + pin, secret[1:] + "." + pin, tok.Encode() + "x", secret + "!." + pin} {
		if _, err := ParseToken(bad); !errors.Is(err, core.ErrInvalid) || (len(bad) > 5 && strings.Contains(err.Error(), bad)) {
			t.Errorf("ParseToken(%q) = %v", bad, err)
		}
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		if strings.Contains(fmt.Sprintf(format, tok), secret) {
			t.Errorf("%s reveals the secret", format)
		}
	}
}

func TestParseCSRRejects(t *testing.T) {
	key, err := NewKey()
	if err != nil {
		t.Fatal(err)
	}
	badID, err := NewCSR("not-an-id", key)
	if err != nil {
		t.Fatal(err)
	}
	tampered, err := NewCSR(NewNodeID(), key)
	if err != nil {
		t.Fatal(err)
	}
	tampered[len(tampered)-1] ^= 1
	for name, der := range map[string][]byte{"garbage": []byte("x"), "bad ID": badID, "tampered": tampered} {
		if _, err := ParseCSR(der); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
