// Package raft keeps a log of commands identical on all nodes and applies it
// to a state machine. It implements core.Consensus, following the Raft paper
// and Diego Ongaro's dissertation ("the dissertation" below).
//
// # Structure
//
// One goroutine, the event loop (Raft.runLoop), owns all protocol state: term,
// vote, log, role, commit index, peers. Nothing else reads or writes it, so
// there are no locks around it and every handler can be read as sequential
// code. Other goroutines hand the loop a function to run, with Raft.do (wait
// for the result) or Raft.post (do not wait). They are:
//
//   - one short-lived goroutine per outgoing RPC (Raft.rpc), which posts the
//     answer back to the loop;
//   - gRPC handlers for incoming RPCs (transport.go), which validate a message
//     and then run its handler on the loop;
//   - the applier (apply.go), the only caller of the state machine. The loop
//     gives it one batch of committed entries at a time;
//   - a writer while a snapshot is saved, and a notifier for Options.OnEvent.
//
// One turn of the loop handles all queued events, then the timers, then
// flushes. The flush gives group commit: all commands proposed during a turn
// go to the followers in one message and to the disk in one transaction. The
// loop also publishes a copy of its state (view.go) for Status and for callers
// that wait for a leader or for an applied index. Replies to callers are queued
// during the turn and sent after that (Raft.settle), so Status reflects the
// effect of a call as soon as the call returns.
//
// # Files
//
//   - raft.go: options, life cycle, the event loop and its flush
//   - log.go, storage.go, snapshotstore.go: the log in memory and in bbolt
//   - election.go: timeouts, pre-vote, votes, role changes
//   - replication.go: AppendEntries on both sides, commit index, check-quorum
//   - snapshot.go: taking, sending and installing snapshots, log compaction
//   - membership.go: configurations and changes to them
//   - transfer.go: leadership transfer
//   - read.go: ReadIndex, which Barrier builds on
//   - apply.go: applying entries and answering the callers that wait for them
//   - client.go: Propose and Barrier, including forwarding to the leader
//   - transport.go, validate.go: gRPC service, checks of incoming messages
//
// # Life of a command
//
// Propose on a follower forwards the command to the leader. The leader appends
// it to its log in memory and registers the caller in Raft.waiters. The flush
// sends it to all peers and meanwhile syncs it to the leader's disk. A follower
// syncs it before it answers. Once a majority has it, the commit index moves,
// the applier runs it, and the caller gets the state machine's result.
//
// # Safety rules and where they are enforced
//
//   - One vote per term: handleRequestVote and startElection persist term and
//     vote (setTerm) before any message mentions them.
//   - Only a node with all committed entries can win: handleRequestVote
//     compares the last log term and index.
//   - Logs that agree on one entry agree on all before it: handleAppendEntries
//     checks the entry before the new ones and mergeEntries removes conflicts.
//     A committed entry is never removed.
//   - Entries are on disk before they are acknowledged: mergeEntries on a
//     follower; a leader counts itself only up to Raft.persisted.
//   - Only entries of the current term are committed by counting:
//     advanceLeaderCommit. A new leader's no-op commits what came before.
//   - A follower commits only what the leader's message proved to match:
//     handleAppendEntries.
//   - Majorities of consecutive configurations overlap: changeConfig changes
//     one server at a time, and only after the previous change and an entry of
//     the current term are committed. A configuration is in force once it is in
//     the log (trackConfig) and is rolled back with it (forgetConfigsFrom).
//   - A snapshot replaces the log in one transaction, after its checksum was
//     verified: receiveSnapshot and storage.commitSnapshot.
//   - After a failed disk write the node stops (Raft.fail), because it no longer
//     knows what it has promised.
//
// # Staying available
//
//   - Pre-vote: a node asks whether it could win before it raises its term, so
//     a node that was cut off does not depose the leader when it returns.
//   - Leader stickiness: nodes that hear a leader ignore vote requests, so a
//     removed node cannot disturb. A leadership transfer sets a flag to pass.
//   - Check-quorum: a leader without contact to a majority steps down.
//   - A removed voter may still campaign until it knows that its removal is
//     committed (mayCampaign), because it may be the only one able to do so.
//
// # What a caller learns
//
// Propose returns core.ErrNoLeader only if the command certainly is in no log
// and never will be. It returns core.ErrCommitUnknown whenever it cannot tell:
// the command was handed to a leader, and then the leader lost its position,
// the connection broke or the caller's time ran out. Only certain failures are
// retried, so one call commits a command at most once.
//
// Barrier asks the leader for its commit index. The leader first proves with a
// round of messages that it still leads. The caller then waits until its own
// state machine has reached that index. No clock is involved, so clock drift
// cannot cause a stale read.
//
// # Limits
//
// The retained log is held in memory. It is compacted every
// Options.SnapshotThreshold entries or 64 MB. A node that has lost its storage
// must join again under a new ID, because it has forgotten its votes.
package raft
