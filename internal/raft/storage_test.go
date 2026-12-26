package raft

import (
	"errors"
	"io"
	"testing"

	bolt "go.etcd.io/bbolt"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

func openTestStorage(t *testing.T) *storage {
	t.Helper()
	s, err := openStorage(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.close() })
	return s
}

func writeTestSnapshot(t *testing.T, s *storage, data []byte, index uint64) uint64 {
	t.Helper()
	w, err := s.newSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	meta := &meshv1.SnapshotMeta{
		LastIncludedIndex: index, LastIncludedTerm: 1, Size: w.size, Sha256: w.hash.Sum(nil),
		Configuration: encodeServers([]core.RaftServer{{ID: "a", Voter: true}}),
	}
	if err := s.commitSnapshot(w.id, meta, index, 1, true); err != nil {
		t.Fatal(err)
	}
	return w.id
}

func snapshotIDs(t *testing.T, s *storage) []uint64 {
	t.Helper()
	var ids []uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSnapshots).ForEachBucket(func(k []byte) error {
			ids = append(ids, decodeUint64(k))
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func TestPinnedSnapshotOutlivesItsSuccessor(t *testing.T) {
	s := openTestStorage(t)
	first := writeTestSnapshot(t, s, make([]byte, 3*snapshotChunkSize+7), 5)
	st, err := s.load()
	if err != nil {
		t.Fatal(err)
	}
	reader := s.openSnapshot(first, st.snapshot)
	second := writeTestSnapshot(t, s, []byte("second"), 9)
	if err := s.unpin(second); err != nil {
		t.Fatal(err)
	}
	if n, err := io.Copy(io.Discard, reader); err != nil || n != 3*snapshotChunkSize+7 {
		t.Errorf("read %d bytes of the pinned snapshot: %v", n, err)
	}
	if err := s.unpin(first); err != nil {
		t.Fatal(err)
	}
	if ids := snapshotIDs(t, s); len(ids) != 1 || ids[0] != second {
		t.Errorf("snapshots left: %v, want only %d", ids, second)
	}
}

func TestStorageRefusesDamage(t *testing.T) {
	entries := []*meshv1.Entry{cmdEntry(1, 1, "a"), cmdEntry(2, 1, "b"), cmdEntry(3, 1, "c")}
	tests := []struct {
		name   string
		damage func(*bolt.Tx) error
	}{
		{"gap in the log", func(tx *bolt.Tx) error { return tx.Bucket(bucketLog).Delete(encodeUint64(2)) }},
		{"garbage entry", func(tx *bolt.Tx) error { return tx.Bucket(bucketLog).Put(encodeUint64(2), []byte{0xff}) }},
		{"garbage snapshot metadata", func(tx *bolt.Tx) error {
			return tx.Bucket(bucketMeta).Put(keySnapshotMeta, []byte{0xff})
		}},
		{"log base without a snapshot", func(tx *bolt.Tx) error {
			return tx.Bucket(bucketMeta).Put(keyBase, append(encodeUint64(7), encodeUint64(1)...))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := openTestStorage(t)
			if err := s.appendEntries(entries); err != nil {
				t.Fatal(err)
			}
			if st, err := s.load(); err != nil || st.log.last() != 3 {
				t.Fatalf("undamaged log: last %d, %v", st.log.last(), err)
			}
			if err := s.db.Update(tt.damage); err != nil {
				t.Fatal(err)
			}
			if _, err := s.load(); err == nil {
				t.Error("the damage was not noticed")
			}
		})
	}
}

func TestDamagedSnapshotStopsStartup(t *testing.T) {
	dir := t.TempDir()
	s, err := openStorage(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	id := writeTestSnapshot(t, s, []byte(`{"index":5}`), 5)
	err = s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketSnapshots).Bucket(encodeUint64(id)).Put(encodeUint64(0), []byte(`{"index":6}`))
	})
	if err := errors.Join(err, s.close()); err != nil {
		t.Fatal(err)
	}
	_, err = New(Options{ID: "a", Dir: dir, Peers: &grpcPeers{}, StateMachine: newKV("a", newChecker())})
	if !errors.Is(err, errSnapshotCorrupt) {
		t.Errorf("got %v", err)
	}
}

func TestDirectoryIsLocked(t *testing.T) {
	opts := Options{ID: "a", Dir: t.TempDir(), Peers: &grpcPeers{}, StateMachine: newKV("a", newChecker())}
	r, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if second, err := New(opts); err == nil {
		_ = second.Close()
		t.Error("two nodes opened the same directory")
	}
}

func TestOptionsAreChecked(t *testing.T) {
	good := Options{ID: "a", Dir: t.TempDir(), Peers: &grpcPeers{}, StateMachine: newKV("a", newChecker())}
	for name, edit := range map[string]func(*Options){
		"no ID":             func(o *Options) { o.ID = "" },
		"no peers":          func(o *Options) { o.Peers = nil },
		"slow heartbeat":    func(o *Options) { o.HeartbeatInterval = defaultElectionMin },
		"no election range": func(o *Options) { o.ElectionTimeoutMin = o.ElectionTimeoutMax },
	} {
		opts := good
		opts.ElectionTimeoutMin, opts.ElectionTimeoutMax = defaultElectionMin, defaultElectionMax
		edit(&opts)
		if r, err := New(opts); err == nil {
			_ = r.Close()
			t.Errorf("%s was accepted", name)
		}
	}
}
