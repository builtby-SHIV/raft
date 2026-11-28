package tests

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"raft/proto"
	"raft/raft"
	"raft/storage"
)

// TestDefaultPeersExcludeSelf checks the static peer list from the public
// state snapshot: a node never advertises itself as a replication target.
func TestDefaultPeersExcludeSelf(t *testing.T) {
	for _, self := range []string{":7001", "127.0.0.1:7003", "localhost:7005"} {
		ctx, cancel := context.WithCancel(context.Background())
		ns := raft.NewNodeState(1, ":8001", self, t.TempDir(), raft.RoleFollower, ctx, nil)
		if ns == nil {
			cancel()
			t.Fatalf("failed to init NodeState for %s", self)
		}

		peers := ns.SnapshotState(0).Node.Peers
		if len(peers) != len(raft.DefaultPeers)-1 {
			_ = ns.Close()
			cancel()
			t.Fatalf("expected %d peers for self %s, got %d: %v", len(raft.DefaultPeers)-1, self, len(peers), peers)
		}

		_, selfPort, err := net.SplitHostPort(self)
		if err != nil {
			_ = ns.Close()
			cancel()
			t.Fatalf("invalid self address %s: %v", self, err)
		}
		for _, peer := range peers {
			_, peerPort, _ := net.SplitHostPort(peer)
			if peerPort == selfPort {
				_ = ns.Close()
				cancel()
				t.Fatalf("peer %s must not be advertised for self %s", peer, self)
			}
		}
		_ = ns.Close()
		cancel()
	}
}

func TestHydrateEntriesFromLogOnStartup(t *testing.T) {
	tempDir := t.TempDir()

	wal, err := storage.OpenWAL(tempDir, false, 1024*1024, 10)
	if err != nil {
		t.Fatalf("failed to open wal: %v", err)
	}
	_ = wal.WriteEntry(1, proto.Command_PUT, "k1", []byte("v1"), 1)
	_ = wal.WriteEntry(2, proto.Command_PUT, "k2", []byte("v2"), 1)
	_ = wal.WriteEntry(3, proto.Command_DELETE, "k1", nil, 2)
	_ = wal.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ns := raft.NewNodeState(1, ":8001", ":9001", tempDir, raft.RoleFollower, ctx, nil)
	if ns == nil {
		t.Fatalf("failed to initialize NodeState")
	}
	defer ns.Close()

	state := ns.SnapshotState(0)
	if len(state.Log) != 3 {
		t.Fatalf("expected 3 hydrated entries, got %d", len(state.Log))
	}
	if state.Log[0].Index != 1 || state.Log[0].Term != 1 || state.Log[0].Key != "k1" || state.Log[0].Value == nil || *state.Log[0].Value != "v1" {
		t.Fatalf("unexpected entry 0: %+v", state.Log[0])
	}
	if state.Log[1].Index != 2 || state.Log[1].Term != 1 || state.Log[1].Key != "k2" || state.Log[1].Value == nil || *state.Log[1].Value != "v2" {
		t.Fatalf("unexpected entry 1: %+v", state.Log[1])
	}
	if state.Log[2].Index != 3 || state.Log[2].Term != 2 || state.Log[2].Key != "k1" || state.Log[2].Command != "DELETE" {
		t.Fatalf("unexpected entry 2: %+v", state.Log[2])
	}
	if got, ok := state.KV["k2"]; !ok || got != "v2" {
		t.Fatalf("state machine did not rebuild k2: %q ok=%v", got, ok)
	}
	if _, ok := state.KV["k1"]; ok {
		t.Fatalf("state machine kept a deleted key")
	}
}

func TestLeaderInitNextAndMatchIndex(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Empty log: nextIndex starts at 1 and matchIndex at 0.
	empty := raft.NewNodeState(1, ":8001", ":9001", t.TempDir(), raft.RoleLeader, ctx, nil)
	if empty == nil {
		t.Fatalf("failed to create empty NodeState")
	}
	defer empty.Close()
	empty.AddPeer(":9002")
	empty.AddPeer(":9003")

	leader := empty.SnapshotState(0).Leader
	if leader == nil {
		t.Fatalf("leader status missing")
	}
	if leader.NextIndex[":9002"] != 1 || leader.MatchIndex[":9002"] != 0 {
		t.Fatalf("expected nextIndex=1, matchIndex=0 for empty log; got next=%d, match=%d",
			leader.NextIndex[":9002"], leader.MatchIndex[":9002"])
	}
	if leader.NextIndex[":9003"] != 1 || leader.MatchIndex[":9003"] != 0 {
		t.Fatalf("expected nextIndex=1, matchIndex=0 for empty log; got next=%d, match=%d",
			leader.NextIndex[":9003"], leader.MatchIndex[":9003"])
	}

	// Populated log: nextIndex starts after the last entry.
	tempDir := t.TempDir()
	wal, err := storage.OpenWAL(tempDir, false, 1024*1024, 10)
	if err != nil {
		t.Fatalf("failed to open wal: %v", err)
	}
	for i := 1; i <= 5; i++ {
		_ = wal.WriteEntry(uint64(i), proto.Command_PUT, "key", []byte("val"), 2)
	}
	_ = wal.Close()

	populated := raft.NewNodeState(1, ":8001", ":9001", tempDir, raft.RoleLeader, ctx, nil)
	if populated == nil {
		t.Fatalf("failed to create populated NodeState")
	}
	defer populated.Close()
	populated.AddPeer(":9002")
	populated.AddPeer(":9003")

	leader = populated.SnapshotState(0).Leader
	if leader.NextIndex[":9002"] != 6 || leader.MatchIndex[":9002"] != 0 {
		t.Fatalf("expected nextIndex=6, matchIndex=0; got next=%d, match=%d",
			leader.NextIndex[":9002"], leader.MatchIndex[":9002"])
	}
	if leader.NextIndex[":9003"] != 6 || leader.MatchIndex[":9003"] != 0 {
		t.Fatalf("expected nextIndex=6, matchIndex=0; got next=%d, match=%d",
			leader.NextIndex[":9003"], leader.MatchIndex[":9003"])
	}
}

// TestTransportAppendEntriesRoundTrip drives the exported transport client
// against a loopback peer and verifies the wire format and reply type.
func TestTransportAppendEntriesRoundTrip(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()
	serverAddr := ln.Addr().String()

	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()

		msgType, msg, err := raft.DecodeAndReadMessage(conn)
		if err != nil {
			errCh <- err
			return
		}
		if msgType != raft.TypeAppendEntries {
			errCh <- errors.New("unexpected message type")
			return
		}
		args, ok := msg.(*proto.AppendEntriesArgs)
		if !ok {
			errCh <- errors.New("unexpected AppendEntries payload")
			return
		}
		errCh <- raft.EncodeAndWriteMessage(conn, raft.TypeAppendEntriesReply, &proto.AppendEntriesReply{
			Term:    args.Term,
			Success: true,
		})
	}()

	tp := raft.NewTCPTransport(":0", "127.0.0.1:0", ctx)
	tp.Add(serverAddr)

	value := "v1"
	reply, err := tp.AppendEntries(serverAddr, &proto.AppendEntriesArgs{
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		LeaderCommit: 0,
		Entries: []*proto.KVPair{{
			Key:     "k1",
			Value:   &value,
			Command: proto.Command_PUT,
		}},
	})
	if err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if reply == nil || !reply.Success || reply.Term != 1 {
		t.Fatalf("unexpected reply: %+v", reply)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("peer: %v", err)
	}
}

func TestTransportInstallSnapshotRoundTrip(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer ln.Close()
	serverAddr := ln.Addr().String()

	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()

		msgType, msg, err := raft.DecodeAndReadMessage(conn)
		if err != nil {
			errCh <- err
			return
		}
		if msgType != raft.TypeInstallSnapShot {
			errCh <- errors.New("unexpected message type")
			return
		}
		args, ok := msg.(*proto.InstallSnapShotArgs)
		if !ok {
			errCh <- errors.New("unexpected InstallSnapShot payload")
			return
		}
		errCh <- raft.EncodeAndWriteMessage(conn, raft.TypeInstallSnapShotReply, &proto.InstallSnapShotReply{
			Term:    args.Term,
			Offset:  uint64(len(args.Data)),
			Success: true,
			Done:    args.Done,
		})
	}()

	tp := raft.NewTCPTransport(":0", "127.0.0.1:0", ctx)
	tp.Add(serverAddr)

	reply, err := tp.SendInstallSnapshots(serverAddr, &proto.InstallSnapShotArgs{
		Term:              1,
		LeaderId:          1,
		LastIncludedIndex: 5,
		LastIncludedTerm:  1,
		Offset:            0,
		Data:              []byte("snapshot-body"),
		Done:              true,
	})
	if err != nil {
		t.Fatalf("SendInstallSnapshots: %v", err)
	}
	if reply == nil || !reply.Success || !reply.Done {
		t.Fatalf("unexpected reply: %+v", reply)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("peer: %v", err)
	}
}

// TestLeaderApplyCommitsToFollower exercises the public path: a command
// submitted to the leader is written to the WAL, replicated, committed,
// applied to the local state, and eventually visible on a follower.
func TestLeaderApplyCommitsToFollower(t *testing.T) {
	c := newTestCluster(t, 3)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := c.nodes[0].ns.Apply(ctx, &raft.ClientCmd{
		Command: proto.Command_PUT,
		Key:     "alpha",
		Value:   "beta",
	}); err != nil {
		t.Fatalf("Apply on leader: %v", err)
	}

	if got, ok := c.nodes[0].ns.Get("alpha"); !ok || got != "beta" {
		t.Fatalf("leader did not apply committed value: %q, %v", got, ok)
	}
	if c.snapshot(0).Node.CommitIndex == 0 {
		t.Fatalf("expected leader CommitIndex to advance")
	}

	c.waitValue("alpha", "beta")
}

func TestApplyRejectedOnFollower(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ns := raft.NewNodeState(2, ":0", reserveAddr(t), t.TempDir(), raft.RoleFollower, ctx, nil)
	if ns == nil {
		t.Fatalf("failed to initialize follower")
	}
	defer ns.Close()

	applyCtx, applyCancel := context.WithTimeout(context.Background(), time.Second)
	defer applyCancel()

	err := ns.Apply(applyCtx, &raft.ClientCmd{Command: proto.Command_PUT, Key: "k", Value: "v"})
	if !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}
}
