package raft

import (
	"slices"
	"sort"

	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// memLog is the in-memory copy of the retained log. It mirrors the storage and
// adds the entries a leader has accepted but not yet persisted.
//
// base and baseTerm describe the last entry that was compacted away; entry i
// is entries[i-base-1]. Entries are never modified once they are in the log, so
// pointers to them may be shared with other goroutines. The slice itself may
// not: every method that hands entries out copies the slice.
type memLog struct {
	base     uint64
	baseTerm uint64
	entries  []*meshv1.Entry
}

func (l *memLog) last() uint64 { return l.base + uint64(len(l.entries)) }

func (l *memLog) lastTerm() uint64 {
	term, _ := l.term(l.last())
	return term
}

func (l *memLog) at(index uint64) *meshv1.Entry { return l.entries[index-l.base-1] }

// term returns the term of the entry at index, and false when the entry is
// compacted or does not exist.
func (l *memLog) term(index uint64) (uint64, bool) {
	switch {
	case index == l.base:
		return l.baseTerm, true
	case index < l.base || index > l.last():
		return 0, false
	default:
		return l.at(index).GetTerm(), true
	}
}

// from returns the entries starting at index, up to limit entries and up to
// maxBytes of data, but always at least one if there is any.
func (l *memLog) from(index uint64, limit, maxBytes int) []*meshv1.Entry {
	if index <= l.base || index > l.last() {
		return nil
	}
	rest := l.entries[index-l.base-1:]
	count, size := 0, 0
	for count < len(rest) && count < limit {
		size += len(rest[count].GetData()) + entryOverhead
		if count > 0 && size > maxBytes {
			break
		}
		count++
	}
	return slices.Clone(rest[:count])
}

// bytes returns the size of the retained entries first..last.
func (l *memLog) bytes(first, last uint64) int {
	size := 0
	for i := max(first, l.base+1); i <= min(last, l.last()); i++ {
		size += len(l.at(i).GetData()) + entryOverhead
	}
	return size
}

func (l *memLog) append(entries ...*meshv1.Entry) { l.entries = append(l.entries, entries...) }

// truncate drops the entry at index and everything after it.
func (l *memLog) truncate(index uint64) {
	keep := index - l.base - 1
	clear(l.entries[keep:])
	l.entries = l.entries[:keep]
}

// compact drops everything up to and including index.
func (l *memLog) compact(index uint64) {
	term, ok := l.term(index)
	if !ok || index == l.base {
		return
	}
	l.entries = slices.Clone(l.entries[index-l.base:])
	l.base, l.baseTerm = index, term
}

func (l *memLog) reset(base, baseTerm uint64) {
	l.base, l.baseTerm, l.entries = base, baseTerm, nil
}

// firstOfTerm returns the first retained index whose term is at least term.
// Terms never decrease along a log, so a binary search finds it.
func (l *memLog) firstOfTerm(term uint64) uint64 {
	i := sort.Search(len(l.entries), func(i int) bool { return l.entries[i].GetTerm() >= term })
	return l.base + 1 + uint64(i) //nolint:gosec // G115: Search returns 0..len.
}

// lastOfTerm returns the last index that has exactly the given term.
func (l *memLog) lastOfTerm(term uint64) (uint64, bool) {
	index := l.firstOfTerm(term+1) - 1
	got, ok := l.term(index)
	return index, ok && got == term
}
