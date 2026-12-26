package raft

import (
	"crypto/sha256"
	"fmt"

	"github.com/shahpriyansh04/project-mesh/internal/core"
	"github.com/shahpriyansh04/project-mesh/internal/gen/meshv1"
)

// maxNumber bounds terms and indexes from the network, so that arithmetic on
// them cannot overflow.
const maxNumber = 1 << 62

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %w", errInvalidMessage, fmt.Errorf(format, args...))
}

// validateSender checks what every message from another node carries. Nodes
// never send messages to themselves.
func validateSender(self core.NodeID, sender string, term uint64) error {
	if sender == "" || core.NodeID(sender) == self {
		return invalidf("bad sender %q", sender)
	}
	if term == 0 || term > maxNumber {
		return invalidf("bad term %d", term)
	}
	return nil
}

func validateVote(self core.NodeID, req *meshv1.RequestVoteRequest) error {
	if err := validateSender(self, req.GetCandidateId(), req.GetTerm()); err != nil {
		return err
	}
	if req.GetLastLogIndex() > maxNumber || req.GetLastLogTerm() > req.GetTerm() {
		return invalidf("bad log position of candidate")
	}
	return nil
}

func validateAppend(self core.NodeID, req *meshv1.AppendEntriesRequest) error {
	if err := validateSender(self, req.GetLeaderId(), req.GetTerm()); err != nil {
		return err
	}
	index, term := req.GetPrevLogIndex(), req.GetPrevLogTerm()
	if index > maxNumber || term > req.GetTerm() || (index == 0) != (term == 0) {
		return invalidf("bad previous entry %d of term %d", index, term)
	}
	for _, entry := range req.GetEntries() {
		index++
		if entry.GetIndex() != index || entry.GetTerm() < max(term, 1) || entry.GetTerm() > req.GetTerm() {
			return invalidf("entry %d of term %d does not follow the one before", entry.GetIndex(), entry.GetTerm())
		}
		term = entry.GetTerm()
		switch entry.GetType() {
		case meshv1.EntryType_ENTRY_TYPE_COMMAND, meshv1.EntryType_ENTRY_TYPE_NOOP:
		case meshv1.EntryType_ENTRY_TYPE_CONFIG:
			if _, err := decodeConfig(entry.GetData()); err != nil {
				return err
			}
		default:
			return invalidf("entry %d has unknown type %d", index, entry.GetType())
		}
	}
	return nil
}

// validateSnapshot checks the first message of a snapshot stream and returns
// the servers it lists.
func validateSnapshot(self core.NodeID, req *meshv1.InstallSnapshotRequest) ([]core.RaftServer, error) {
	if err := validateSender(self, req.GetLeaderId(), req.GetTerm()); err != nil {
		return nil, err
	}
	meta := req.GetMeta()
	index, term := meta.GetLastIncludedIndex(), meta.GetLastIncludedTerm()
	if index == 0 || index > maxNumber || term == 0 || term > req.GetTerm() || len(meta.GetSha256()) != sha256.Size {
		return nil, invalidf("bad snapshot metadata")
	}
	return decodeServers(meta.GetConfiguration())
}
