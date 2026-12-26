package main

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

// runPlain runs a command as a script does, without a terminal.
func runPlain(t *testing.T, stdin string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err = run(t.Context(), args, strings.NewReader(stdin), &out, &errOut)
	return out.String(), errOut.String(), err
}

func TestWithoutATerminalNothingIsAsked(t *testing.T) {
	t.Chdir(t.TempDir()) // the data directory is relative by default
	const path = "mesh.yaml"
	if _, stderr, err := runPlain(t, ""); err == nil || !strings.Contains(stderr, "Usage:") {
		t.Errorf("no arguments: %v, %q", err, stderr)
	}
	for _, args := range [][]string{
		{"join", "--config", path, "--name", "a", "--advertise", "127.0.0.1"},
		{"init", "--config", path},
		{"watch", "--config", path},
		{"status", "--config", path},
	} {
		if _, _, err := runPlain(t, "", args...); err == nil {
			t.Errorf("%v: no error", args)
		}
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a failed command left a config file: %v", err)
	}
}

func TestInitCreatesConfigAndMembership(t *testing.T) {
	t.Chdir(t.TempDir()) // the data directory is relative by default
	const path = "mesh.yaml"
	if member, err := isMember(path); member || err != nil {
		t.Fatalf("before init: %v, %v", member, err)
	}
	if _, _, err := runPlain(t, "", "init", "--config", path, "--name", "a", "--advertise", "127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	if member, err := isMember(path); !member || err != nil {
		t.Fatalf("after init: %v, %v", member, err)
	}
}

func TestHashPasswordFromAPipe(t *testing.T) {
	stdout, _, err := runPlain(t, "correct horse\n", "hash-password")
	if err != nil {
		t.Fatal(err)
	}
	if err := bcrypt.CompareHashAndPassword([]byte(strings.TrimSpace(stdout)), []byte("correct horse")); err != nil {
		t.Error(err)
	}
	if _, _, err := runPlain(t, "short\n", "hash-password"); err == nil {
		t.Error("a short password was accepted")
	}
}
