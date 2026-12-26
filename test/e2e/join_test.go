//go:build e2e

package e2e

import (
	"encoding/base64"
	"errors"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/test/harness"
)

func newToken(t *testing.T, n *harness.Node) harness.JoinToken {
	t.Helper()
	token, err := n.API.CreateJoinToken(t.Context())
	must(t, err)
	return token
}

// wantJoinError runs join and expects exit code 1 and a message that matches.
func wantJoinError(t *testing.T, n *harness.Node, server, token, message string) {
	t.Helper()
	_, err := n.Join(t.Context(), server, token)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("join must fail with exit code 1, got: %v", err)
	}
	if !regexp.MustCompile("(?i)" + message).MatchString(err.Error()) {
		t.Errorf("the message must match %q, got: %v", message, err)
	}
}

// F1: a second machine appears in the node list; every failure is explained.
func TestF1Join(t *testing.T) {
	t.Parallel()
	c := harness.NewCluster(t, harness.Options{Nodes: 1})
	first := c.Nodes[0]

	token := newToken(t, first)
	if life := time.Until(token.ExpiresAt); life < 9*time.Minute || life > 11*time.Minute {
		t.Errorf("the token lives for %s, want 10 minutes", life)
	}
	for _, os := range []string{"macos", "windows", "linux"} {
		if cmd := token.Commands[os]; !strings.Contains(cmd, token.Token) || !strings.Contains(cmd, "join") {
			t.Errorf("the %s command does not join with the token: %q", os, cmd)
		}
	}

	second := c.NewNode(t)
	_, err := second.Join(t.Context(), token.Server, token.Token)
	must(t, err)
	must(t, errors.Join(second.Start(), second.WaitReady(t.Context())))
	for _, n := range []*harness.Node{first, second} {
		harness.Eventually(t, harness.Patience, "both nodes are listed alive", func() error {
			return errors.Join(
				n.CheckLiveness(t.Context(), first.ID, core.Alive), n.CheckLiveness(t.Context(), second.ID, core.Alive))
		})
	}

	outsider := func(name string) *harness.Node { return harness.NewLooseNode(t, name, nil) }
	t.Run("a used token is rejected", func(t *testing.T) {
		wantJoinError(t, outsider("used"), token.Server, token.Token, "used")
	})
	t.Run("an invented token is rejected", func(t *testing.T) {
		_, pin, _ := strings.Cut(token.Token, ".")
		invented := base64.RawURLEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef")) + "." + pin
		wantJoinError(t, outsider("invented"), token.Server, invented, "token")
	})
	t.Run("a token of another cluster is rejected", func(t *testing.T) {
		secret, _, _ := strings.Cut(newToken(t, first).Token, ".")
		foreign := secret + "." + base64.RawURLEncoding.EncodeToString(make([]byte, 32))
		wantJoinError(t, outsider("foreign"), token.Server, foreign, ".")
	})
	t.Run("an unreachable address is reported", func(t *testing.T) {
		port, err := harness.FreePort()
		must(t, err)
		wantJoinError(t, outsider("unreachable"), "127.0.0.1:"+strconv.Itoa(port), newToken(t, first).Token, "reach|refused|connect")
	})
	t.Run("another version is rejected", func(t *testing.T) {
		other, err := harness.BuildVersion("99.0.0")
		must(t, err)
		node := outsider("version")
		node.SetBinary(other)
		wantJoinError(t, node, token.Server, newToken(t, first).Token, "version")
	})
	if nodes, err := first.API.Nodes(t.Context()); err != nil || len(nodes) != 2 {
		t.Errorf("a failed join left a node behind: %+v, %v", nodes, err)
	}
}

// F1: an expired token. The life of a token is not configurable, so the test
// has to wait for it.
func TestF1ExpiredToken(t *testing.T) {
	if os.Getenv("E2E_SLOW") != "1" {
		t.Skip("set E2E_SLOW=1 to wait until a token expires")
	}
	t.Parallel()
	c := harness.NewCluster(t, harness.Options{Nodes: 1})
	token := newToken(t, c.Nodes[0])
	time.Sleep(time.Until(token.ExpiresAt) + 2*time.Second) // the subject of the test is the passing of this time
	wantJoinError(t, harness.NewLooseNode(t, "late", nil), token.Server, token.Token, "expired")
}
