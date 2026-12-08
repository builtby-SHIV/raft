package raft

import (
	"context"
	"testing"
	"time"

	"raft/proto"
	"raft/storage"
)

type logEntry struct{ index, term uint64 }

// newTestFollower builds a follower in term 3 whose WAL and in-memory log
// hold ents, each a PUT of k=old-<index>.
func newTestFollower(t *testing.T, ents ...logEntry) *NodeState {
	t.Helper()
	wal, err := storage.OpenWAL(t.TempDir(), false, 128000, 1000)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wal.Close() })

	ns := &NodeState{
		Log:        wal,
		Role:       RoleFollower,
		RaftState:  &proto.RaftState{Term: 3},
		ssMetaData: &snapShotMetaData{},
		kv:         map[string]string{},
	}
	for _, e := range ents {
		v := "old"
		if err := wal.WriteEntry(e.index, proto.Command_PUT, "k", []byte(v), e.term); err != nil {
			t.Fatal(err)
		}
		ns.entries = append(ns.entries, &appendEntry{
			index: e.index,
			term:  e.term,
			data:  &proto.KVPair{Index: e.index, Term: e.term, Key: "k", Value: &v},
		})
	}
	return ns
}

func put(index, term uint64, value string) *proto.KVPair {
	return &proto.KVPair{Index: index, Term: term, Key: "k", Value: &value, Command: proto.Command_PUT}
}

func logTerms(ns *NodeState) []logEntry {
	out := make([]logEntry, 0, len(ns.entries))
	for _, e := range ns.entries {
		out = append(out, logEntry{e.index, e.term})
	}
	return out
}

func assertLog(t *testing.T, ns *NodeState, want ...logEntry) {
	t.Helper()
	got := logTerms(ns)
	if len(got) != len(want) {
		t.Fatalf("log = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("log = %v, want %v", got, want)
		}
	}
	wal, err := ns.Log.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(wal) != len(want) {
		t.Fatalf("WAL has %d entries, in-memory log has %d", len(wal), len(want))
	}
	for i := range want {
		if wal[i].Index != want[i].index || wal[i].Term != want[i].term {
			t.Fatalf("WAL entry %d = %d@%d, want %d@%d", i, wal[i].Index, wal[i].Term, want[i].index, want[i].term)
		}
	}
}

// Paper Figure 2, AppendEntries rule 2: a follower whose entry at
// prevLogIndex has a different term must reject, even if the logs have the
// same length.
func TestAppendEntriesRejectsPrevLogTermMismatch(t *testing.T) {
	ns := newTestFollower(t, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 2})

	reply, err := ns.handleAppendEntries(&proto.AppendEntriesArgs{
		Term: 3, LeaderID: 1, PrevLogIndex: 3, PrevLogTerm: 3, LeaderCommit: 4,
		Entries: []*proto.KVPair{put(4, 3, "new")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if reply.Success {
		t.Fatal("accepted AppendEntries although the term at prevLogIndex differs")
	}
	if reply.ConflictTerm != 2 || reply.ConflictIndex != 3 {
		t.Fatalf("conflict hint = index %d term %d, want index 3 term 2", reply.ConflictIndex, reply.ConflictTerm)
	}
	if ns.CommitIndex != 0 {
		t.Fatalf("commitIndex = %d after a rejected AppendEntries, want 0", ns.CommitIndex)
	}
	assertLog(t, ns, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 2})
}

// The conflict hint points at the first entry of the conflicting term.
func TestAppendEntriesConflictIndexIsFirstOfTerm(t *testing.T) {
	ns := newTestFollower(t, logEntry{1, 1}, logEntry{2, 2}, logEntry{3, 2}, logEntry{4, 2})

	reply, err := ns.handleAppendEntries(&proto.AppendEntriesArgs{
		Term: 3, LeaderID: 1, PrevLogIndex: 4, PrevLogTerm: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if reply.Success || reply.ConflictTerm != 2 || reply.ConflictIndex != 2 {
		t.Fatalf("reply = %+v, want rejection with conflict index 2 term 2", reply)
	}
}

func TestAppendEntriesRejectsWhenFollowerIsShort(t *testing.T) {
	ns := newTestFollower(t, logEntry{1, 1}, logEntry{2, 1})

	reply, err := ns.handleAppendEntries(&proto.AppendEntriesArgs{
		Term: 3, LeaderID: 1, PrevLogIndex: 5, PrevLogTerm: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if reply.Success || reply.ConflictIndex != 3 || reply.ConflictTerm != 0 {
		t.Fatalf("reply = %+v, want rejection with conflict index 3 and no term", reply)
	}
}

// Paper Figure 2, AppendEntries rule 5: commitIndex is capped at the last
// entry this RPC verified, not the follower's own last index.
func TestHeartbeatDoesNotCommitUnverifiedEntries(t *testing.T) {
	ns := newTestFollower(t, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 2}, logEntry{4, 2})

	reply, err := ns.handleAppendEntries(&proto.AppendEntriesArgs{
		Term: 3, LeaderID: 1, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	if ns.CommitIndex != 2 {
		t.Fatalf("commitIndex = %d, want 2 (entry 3 was never checked against the leader)", ns.CommitIndex)
	}
}

// Paper Figure 2, AppendEntries rules 3 and 4: a conflicting suffix is
// removed from both the in-memory log and the WAL, then replaced.
func TestAppendEntriesTruncatesConflictingSuffix(t *testing.T) {
	ns := newTestFollower(t, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 2}, logEntry{4, 2})

	reply, err := ns.handleAppendEntries(&proto.AppendEntriesArgs{
		Term: 3, LeaderID: 1, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 3,
		Entries: []*proto.KVPair{put(3, 3, "new")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	assertLog(t, ns, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 3})
	if ns.CommitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3", ns.CommitIndex)
	}
	if v := ns.kv["k"]; v != "new" {
		t.Fatalf("kv[k] = %q, want the leader's value", v)
	}
}

// A delayed or duplicated AppendEntries that matches the log must not
// truncate entries that came after it.
func TestStaleAppendEntriesDoesNotTruncate(t *testing.T) {
	ns := newTestFollower(t, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 1})

	reply, err := ns.handleAppendEntries(&proto.AppendEntriesArgs{
		Term: 3, LeaderID: 1, PrevLogIndex: 0, PrevLogTerm: 0, LeaderCommit: 1,
		Entries: []*proto.KVPair{put(1, 1, "old")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reply.Success {
		t.Fatalf("reply = %+v, want success", reply)
	}
	assertLog(t, ns, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 1})
	if ns.CommitIndex != 1 {
		t.Fatalf("commitIndex = %d, want 1", ns.CommitIndex)
	}
}

func TestNextIndexAfterConflict(t *testing.T) {
	leader := newTestFollower(t, logEntry{1, 1}, logEntry{2, 1}, logEntry{3, 3}, logEntry{4, 3})

	cases := []struct {
		name  string
		reply *proto.AppendEntriesReply
		prev  uint64
		want  uint64
	}{
		{"leader lacks the follower's term", &proto.AppendEntriesReply{ConflictIndex: 3, ConflictTerm: 2}, 4, 3},
		{"leader has the follower's term", &proto.AppendEntriesReply{ConflictIndex: 1, ConflictTerm: 1}, 3, 3},
		{"follower log too short", &proto.AppendEntriesReply{ConflictIndex: 2}, 4, 2},
		{"always moves backwards", &proto.AppendEntriesReply{ConflictIndex: 9}, 4, 4},
		{"never below one", &proto.AppendEntriesReply{ConflictIndex: 1}, 0, 1},
	}
	for _, tc := range cases {
		if got := leader.nextIndexAfterConflict(tc.reply, tc.prev); got != tc.want {
			t.Errorf("%s: nextIndex = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// newIsolatedLeader returns a leader in term 2 with no peers, so runLeader
// never dials real cluster ports.
func newIsolatedLeader(t *testing.T) (*NodeState, chan string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ns := NewNodeState(1, "127.0.0.1:0", "127.0.0.1:0", t.TempDir(), RoleLeader, ctx,
		&proto.RaftState{Term: 2, VotedFor: "1"})
	if ns == nil {
		cancel()
		t.Fatal("NewNodeState returned nil")
	}
	ns.tp.mu.Lock()
	ns.tp.Peers = map[string]*peerConn{}
	ns.tp.mu.Unlock()
	t.Cleanup(func() {
		cancel()
		_ = ns.Close()
	})

	done := make(chan string, 1)
	go func() { done <- ns.runLeader() }()
	return ns, done
}

func deliver(t *testing.T, ns *NodeState, msgType byte, msg any) *SendBack {
	t.Helper()
	ev := &RPCEvent{msgType: msgType, sendBack: make(chan *SendBack)}
	switch m := msg.(type) {
	case *proto.AppendEntriesArgs:
		ev.msgRecv = m
	case *proto.InstallSnapShotArgs:
		ev.msgRecv = m
	}
	ns.replyCh <- ev
	select {
	case sb := <-ev.sendBack:
		return sb
	case <-time.After(2 * time.Second):
		t.Fatal("leader never answered the RPC; the sender would block forever")
		return nil
	}
}

// Paper Figure 2, "Rules for Servers": a leader that sees a higher term
// becomes a follower, and it must still answer the RPC.
func TestLeaderStepsDownOnHigherTermAppendEntries(t *testing.T) {
	ns, done := newIsolatedLeader(t)

	sb := deliver(t, ns, TypeAppendEntries, &proto.AppendEntriesArgs{Term: 5, LeaderID: 2})
	reply, ok := sb.msgSent.(*proto.AppendEntriesReply)
	if !ok || !reply.Success || reply.Term != 5 {
		t.Fatalf("reply = %+v, want success in term 5", sb.msgSent)
	}
	select {
	case role := <-done:
		if role != RoleFollower {
			t.Fatalf("runLeader returned %q, want follower", role)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not step down")
	}
	if term := ns.currentTerm(); term != 5 {
		t.Fatalf("term = %d, want 5", term)
	}
}

func TestLeaderRejectsStaleAppendEntries(t *testing.T) {
	ns, done := newIsolatedLeader(t)

	sb := deliver(t, ns, TypeAppendEntries, &proto.AppendEntriesArgs{Term: 1, LeaderID: 2})
	reply, ok := sb.msgSent.(*proto.AppendEntriesReply)
	if !ok || reply.Success || reply.Term != 2 {
		t.Fatalf("reply = %+v, want rejection carrying term 2", sb.msgSent)
	}
	select {
	case role := <-done:
		t.Fatalf("leader left its loop (%q) on a stale AppendEntries", role)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestLeaderStepsDownOnHigherTermInstallSnapshot(t *testing.T) {
	ns, done := newIsolatedLeader(t)

	// A snapshot that is not newer than ours is acknowledged without being
	// installed, which is enough to exercise the step-down path.
	sb := deliver(t, ns, TypeInstallSnapShot, &proto.InstallSnapShotArgs{Term: 4, LeaderId: 2})
	if _, ok := sb.msgSent.(*proto.InstallSnapShotReply); !ok {
		t.Fatalf("reply = %T, want *InstallSnapShotReply", sb.msgSent)
	}
	select {
	case role := <-done:
		if role != RoleFollower {
			t.Fatalf("runLeader returned %q, want follower", role)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not step down")
	}
}
