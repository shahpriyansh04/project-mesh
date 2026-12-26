package raft

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"

	bolt "go.etcd.io/bbolt"

	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// errSnapshotCorrupt means the stored bytes do not match their checksum.
var errSnapshotCorrupt = errors.New("snapshot does not match its checksum")

// snapshotWriter stores the bytes of a new snapshot in chunks, one short
// transaction each, so that a large snapshot never blocks log writes for long.
// The snapshot has no effect until storage.commitSnapshot names it.
type snapshotWriter struct {
	store *storage
	id    uint64
	buf   []byte
	seq   uint64
	size  uint64
	hash  hash.Hash
}

// newSnapshot starts a snapshot and pins it. Whoever finishes with it calls unpin.
func (s *storage) newSnapshot() (*snapshotWriter, error) {
	w := &snapshotWriter{store: s, hash: sha256.New()}
	err := s.update("create snapshot", func(tx *bolt.Tx) error {
		all := tx.Bucket(bucketSnapshots)
		id, err := all.NextSequence()
		if err != nil {
			return err
		}
		w.id = id
		_, err = all.CreateBucket(encodeUint64(id))
		if err == nil {
			// Pinned inside the transaction: once it commits, a concurrent
			// cleanup could otherwise delete the new bucket.
			s.pin(id)
		}
		return err
	})
	return w, err
}

// Write implements io.Writer.
func (w *snapshotWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for len(w.buf) >= snapshotChunkSize {
		if err := w.flush(w.buf[:snapshotChunkSize]); err != nil {
			return 0, err
		}
		w.buf = append(w.buf[:0], w.buf[snapshotChunkSize:]...)
	}
	return len(p), nil
}

func (w *snapshotWriter) flush(chunk []byte) error {
	err := w.store.update("write snapshot chunk", func(tx *bolt.Tx) error {
		bucket := tx.Bucket(bucketSnapshots).Bucket(encodeUint64(w.id))
		if bucket == nil {
			return fmt.Errorf("snapshot %d is gone", w.id)
		}
		return bucket.Put(encodeUint64(w.seq), chunk)
	})
	if err != nil {
		return err
	}
	w.seq++
	w.size += uint64(len(chunk))
	w.hash.Write(chunk)
	return nil
}

// finish writes the last chunk. Size and checksum are valid afterwards.
func (w *snapshotWriter) finish() error {
	if len(w.buf) == 0 {
		return nil
	}
	return w.flush(w.buf)
}

func (s *storage) pin(id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pins[id]++
}

// unpin releases a snapshot and deletes all snapshots that nobody needs.
func (s *storage) unpin(id uint64) error {
	s.mu.Lock()
	if s.pins[id]--; s.pins[id] <= 0 {
		delete(s.pins, id)
	}
	s.mu.Unlock()
	return s.deleteUnusedSnapshots()
}

// deleteUnusedSnapshots removes every snapshot that is neither current nor
// pinned, including what a crash left half written.
func (s *storage) deleteUnusedSnapshots() error {
	unused := func(tx *bolt.Tx) [][]byte {
		current := tx.Bucket(bucketMeta).Get(keySnapshotID)
		s.mu.Lock()
		defer s.mu.Unlock()
		var ids [][]byte
		c := tx.Bucket(bucketSnapshots).Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			if !bytes.Equal(k, current) && s.pins[decodeUint64(k)] == 0 {
				ids = append(ids, bytes.Clone(k))
			}
		}
		return ids
	}
	any := false
	if err := s.db.View(func(tx *bolt.Tx) error { any = len(unused(tx)) > 0; return nil }); err != nil || !any {
		return err
	}
	return s.update("delete old snapshots", func(tx *bolt.Tx) error {
		for _, id := range unused(tx) {
			if err := tx.Bucket(bucketSnapshots).DeleteBucket(id); err != nil {
				return err
			}
		}
		return nil
	})
}

// snapshotReader reads a pinned snapshot. It returns errSnapshotCorrupt instead
// of io.EOF if the content does not match meta.
type snapshotReader struct {
	store *storage
	id    uint64
	meta  *meshv1.SnapshotMeta
	seq   uint64
	size  uint64
	hash  hash.Hash
	rest  []byte
}

func (s *storage) openSnapshot(id uint64, meta *meshv1.SnapshotMeta) *snapshotReader {
	return &snapshotReader{store: s, id: id, meta: meta, hash: sha256.New()}
}

// next returns the next chunk, or io.EOF after the last one.
func (r *snapshotReader) next() ([]byte, error) {
	var chunk []byte
	err := r.store.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(bucketSnapshots).Bucket(encodeUint64(r.id))
		if bucket == nil {
			return fmt.Errorf("snapshot %d is gone", r.id)
		}
		chunk = bytes.Clone(bucket.Get(encodeUint64(r.seq)))
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read snapshot chunk: %w", err)
	}
	if chunk == nil {
		if r.size != r.meta.GetSize() || !bytes.Equal(r.hash.Sum(nil), r.meta.GetSha256()) {
			return nil, errSnapshotCorrupt
		}
		return nil, io.EOF
	}
	r.seq++
	r.size += uint64(len(chunk))
	r.hash.Write(chunk)
	return chunk, nil
}

// Read implements io.Reader.
func (r *snapshotReader) Read(p []byte) (int, error) {
	for len(r.rest) == 0 {
		chunk, err := r.next()
		if err != nil {
			return 0, err
		}
		r.rest = chunk
	}
	n := copy(p, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}
