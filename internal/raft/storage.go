package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"

	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// Layout of the bbolt file. Numbers are 8-byte big-endian, so that bbolt's
// byte order of the log keys is the order of the indexes.
var (
	bucketMeta      = []byte("meta")
	bucketLog       = []byte("log")       // index -> meshv1.Entry
	bucketSnapshots = []byte("snapshots") // snapshot ID -> bucket of chunks

	keyTerm         = []byte("term")
	keyVote         = []byte("vote")
	keyBase         = []byte("base") // index, term of the last compacted entry
	keySnapshotID   = []byte("snapshot_id")
	keySnapshotMeta = []byte("snapshot_meta")
)

// lockTimeout bounds the wait for the file lock, so that starting a node twice
// on one directory fails instead of hanging.
const lockTimeout = 2 * time.Second

// storage persists the Raft state in one bbolt file. Every write method is one
// transaction: it is atomic, and on disk (fsync) when the method returns.
type storage struct {
	db *bolt.DB
	// beforeWrite is nil outside tests, which use it to delay and fail writes.
	beforeWrite func() error

	mu sync.Mutex
	// pins counts the users of a snapshot. A pinned snapshot is not deleted
	// even if a newer one has replaced it.
	pins map[uint64]int
}

// persistedState is everything read back at startup.
type persistedState struct {
	term       uint64
	vote       string
	log        memLog
	snapshotID uint64
	snapshot   *meshv1.SnapshotMeta // nil when there is none
}

func openStorage(dir string, noSync bool) (*storage, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create raft directory: %w", err)
	}
	path := filepath.Join(dir, "raft.db")
	db, err := bolt.Open(path, 0o600, &bolt.Options{
		Timeout:        lockTimeout,
		NoFreelistSync: true,
		FreelistType:   bolt.FreelistMapType,
		NoSync:         noSync,
	})
	if err != nil {
		return nil, fmt.Errorf("open raft storage %s: %w", path, err)
	}
	s := &storage{db: db, pins: map[uint64]int{}}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{bucketMeta, bucketLog, bucketSnapshots} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize raft storage: %w", err), db.Close())
	}
	return s, nil
}

func (s *storage) close() error { return s.db.Close() }

func (s *storage) update(what string, fn func(*bolt.Tx) error) error {
	if s.beforeWrite != nil {
		if err := s.beforeWrite(); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
	}
	if err := s.db.Update(fn); err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}

// load reads the persisted state and checks that it is complete.
func (s *storage) load() (persistedState, error) {
	var st persistedState
	err := s.db.View(func(tx *bolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		st.term = decodeUint64(meta.Get(keyTerm))
		st.vote = string(meta.Get(keyVote))
		if base := meta.Get(keyBase); len(base) == 16 {
			st.log.base, st.log.baseTerm = decodeUint64(base[:8]), decodeUint64(base[8:])
		}
		if raw := meta.Get(keySnapshotMeta); raw != nil {
			st.snapshot = &meshv1.SnapshotMeta{}
			if err := proto.Unmarshal(raw, st.snapshot); err != nil {
				return fmt.Errorf("decode snapshot metadata: %w", err)
			}
			st.snapshotID = decodeUint64(meta.Get(keySnapshotID))
		}
		return tx.Bucket(bucketLog).ForEach(func(k, v []byte) error {
			entry := &meshv1.Entry{}
			if err := proto.Unmarshal(v, entry); err != nil {
				return fmt.Errorf("decode log entry %d: %w", decodeUint64(k), err)
			}
			if entry.GetIndex() != st.log.last()+1 || decodeUint64(k) != entry.GetIndex() {
				return fmt.Errorf("log has a gap: found entry %d after %d", decodeUint64(k), st.log.last())
			}
			st.log.append(entry)
			return nil
		})
	})
	if err != nil {
		return st, fmt.Errorf("read raft storage: %w", err)
	}
	if st.log.base > st.snapshot.GetLastIncludedIndex() || st.log.last() < st.snapshot.GetLastIncludedIndex() {
		return st, fmt.Errorf("read raft storage: log %d..%d does not connect to snapshot %d",
			st.log.base, st.log.last(), st.snapshot.GetLastIncludedIndex())
	}
	return st, nil
}

// saveTerm persists the term together with the vote cast in it.
func (s *storage) saveTerm(term uint64, vote string) error {
	return s.update("save term and vote", func(tx *bolt.Tx) error {
		meta := tx.Bucket(bucketMeta)
		if err := meta.Put(keyTerm, encodeUint64(term)); err != nil {
			return err
		}
		return meta.Put(keyVote, []byte(vote))
	})
}

// appendEntries persists entries. Everything stored at or after the first of
// them is replaced, which is how a follower drops a conflicting suffix.
func (s *storage) appendEntries(entries []*meshv1.Entry) error {
	return s.update("append log entries", func(tx *bolt.Tx) error {
		log := tx.Bucket(bucketLog)
		log.FillPercent = 0.95 // Keys only grow, so pages need no room for inserts.
		if err := deleteFrom(log, entries[0].GetIndex()); err != nil {
			return err
		}
		for _, entry := range entries {
			raw, err := proto.Marshal(entry)
			if err != nil {
				return err
			}
			if err := log.Put(encodeUint64(entry.GetIndex()), raw); err != nil {
				return err
			}
		}
		return nil
	})
}

// commitSnapshot makes the fully written snapshot id the current one and moves
// the log base in the same transaction, so a crash leaves either the old or the
// new state. With resetLog the whole log is dropped, otherwise only the entries
// up to base.
func (s *storage) commitSnapshot(id uint64, meta *meshv1.SnapshotMeta, base, baseTerm uint64, resetLog bool) error {
	raw, err := proto.Marshal(meta)
	if err != nil {
		return fmt.Errorf("encode snapshot metadata: %w", err)
	}
	return s.update("commit snapshot", func(tx *bolt.Tx) error {
		bucket := tx.Bucket(bucketMeta)
		if err := bucket.Put(keySnapshotMeta, raw); err != nil {
			return err
		}
		if err := bucket.Put(keySnapshotID, encodeUint64(id)); err != nil {
			return err
		}
		if err := bucket.Put(keyBase, append(encodeUint64(base), encodeUint64(baseTerm)...)); err != nil {
			return err
		}
		if resetLog {
			if err := tx.DeleteBucket(bucketLog); err != nil {
				return err
			}
			_, err := tx.CreateBucket(bucketLog)
			return err
		}
		return deleteUpTo(tx.Bucket(bucketLog), base)
	})
}

func deleteFrom(log *bolt.Bucket, index uint64) error {
	c := log.Cursor()
	// The common case is an append at the end, where nothing has to go.
	if last, _ := c.Last(); last == nil || decodeUint64(last) < index {
		return nil
	}
	return deleteKeys(log, func(yield func([]byte) bool) {
		for k, _ := c.Seek(encodeUint64(index)); k != nil && yield(k); k, _ = c.Next() {
		}
	})
}

func deleteUpTo(log *bolt.Bucket, index uint64) error {
	c := log.Cursor()
	return deleteKeys(log, func(yield func([]byte) bool) {
		for k, _ := c.First(); k != nil && decodeUint64(k) <= index && yield(k); k, _ = c.Next() {
		}
	})
}

// deleteKeys collects the keys first: deleting while a cursor moves can make
// bbolt skip entries.
func deleteKeys(log *bolt.Bucket, seq func(yield func([]byte) bool)) error {
	var keys [][]byte
	for k := range seq {
		keys = append(keys, append([]byte(nil), k...))
	}
	for _, k := range keys {
		if err := log.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func encodeUint64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

func decodeUint64(b []byte) uint64 {
	if len(b) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}
