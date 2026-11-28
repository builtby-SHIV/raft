package tests

import (
	"fmt"
	"strings"
	"testing"

	"raft/proto"
	"raft/storage"
)

// seedSnapshotWAL writes entries, snapshots them, and leaves one entry after
// the snapshot. The resulting node starts with a compacted log, which forces
// the leader to stream a snapshot to any follower that is still behind.
func seedSnapshotWAL(t *testing.T, dir string, entries int, valueSize int) {
	t.Helper()

	wal, err := storage.OpenWAL(dir, false, 4*1024*1024, 100)
	if err != nil {
		t.Fatalf("failed to open wal: %v", err)
	}

	for i := 1; i <= entries; i++ {
		value := fmt.Sprintf("v-%d", i)
		if valueSize > 0 {
			value = strings.Repeat("x", valueSize)
		}
		if err := wal.WriteEntry(uint64(i), proto.Command_PUT, fmt.Sprintf("k-%d", i), []byte(value), 0); err != nil {
			_ = wal.Close()
			t.Fatalf("failed to write entry %d: %v", i, err)
		}
	}

	if _, err := wal.CreateSnapshot(); err != nil {
		_ = wal.Close()
		t.Fatalf("failed to create snapshot: %v", err)
	}

	// A leader with an entirely compacted log has to exercise the snapshot
	// path too; keep one live entry so normal AppendEntries can resume.
	if err := wal.WriteEntry(uint64(entries+1), proto.Command_PUT, "after-snapshot", []byte("live"), 0); err != nil {
		_ = wal.Close()
		t.Fatalf("failed to write entry after snapshot: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("failed to close wal: %v", err)
	}
}

func dumpCluster(t *testing.T, c *testCluster) {
	t.Helper()
	for i := range c.nodes {
		state := c.snapshot(i)
		t.Logf("N%d role=%s commit=%d last=%d snap=%d/%d kv=%d log=%d",
			state.Node.ID, state.Node.Role, state.Node.CommitIndex, state.Node.LastIndex,
			state.Snapshot.LastIncludedIndex, state.Snapshot.LastIncludedTerm,
			len(state.KV), len(state.Log))
		if state.Leader != nil {
			t.Logf("  next=%v match=%v inflight=%v", state.Leader.NextIndex, state.Leader.MatchIndex, state.Leader.Inflight)
		}
		for _, ev := range state.Events {
			if strings.Contains(ev.Type, "snapshot") || strings.Contains(ev.Type, "append") || strings.Contains(ev.Type, "commit") || strings.Contains(ev.Type, "role") {
				t.Logf("  event %s: %s", ev.Type, ev.Message)
			}
		}
	}
}

// TestLaggingFollowerCatchesUpThroughSnapshot starts a leader whose log has
// been compacted into a snapshot, plus two empty followers. The followers can
// only catch up if the leader streams the snapshot and then resumes entries.
func TestLaggingFollowerCatchesUpThroughSnapshot(t *testing.T) {
	const entries = 12

	c := newTestClusterWithPrepare(t, 3, func(i int, dir string) {
		if i == 0 {
			seedSnapshotWAL(t, dir, entries, 0)
		}
	})
	defer func() {
		if t.Failed() {
			dumpCluster(t, c)
		}
	}()

	waitFor(t, waitTimeout, "leader to expose its snapshot", func() bool {
		return c.snapshot(0).Snapshot.LastIncludedIndex == entries
	})

	for _, i := range []int{1, 2} {
		waitFor(t, waitTimeout, fmt.Sprintf("N%d to install the snapshot", c.nodes[i].id), func() bool {
			return c.snapshot(i).Snapshot.LastIncludedIndex >= entries
		})
	}

	// Installing a snapshot must rebuild the follower state machine, not just
	// move its metadata.
	for _, i := range c.liveNodes() {
		for keyIndex := 1; keyIndex <= entries; keyIndex++ {
			key := fmt.Sprintf("k-%d", keyIndex)
			if _, ok := c.get(i, key); !ok {
				t.Fatalf("N%d state machine is missing snapshot key %q", c.nodes[i].id, key)
			}
		}
	}

	c.waitValue("after-snapshot", "live")
	c.waitCommitCaughtUp()

	want := c.snapshot(0)
	for _, i := range []int{1, 2} {
		got := c.snapshot(i)
		if got.Snapshot.LastIncludedIndex != want.Snapshot.LastIncludedIndex {
			t.Fatalf("N%d snapshot=%d, leader=%d", c.nodes[i].id, got.Snapshot.LastIncludedIndex, want.Snapshot.LastIncludedIndex)
		}
		identicalLogs(t, want, got, fmt.Sprintf("N%d after snapshot catch-up", c.nodes[i].id))
	}
}

// TestSnapshotTransferSpansMultipleChunks uses snapshot values larger than
// the 64 KiB chunk size so the follower has to reassemble several RPCs.
func TestSnapshotTransferSpansMultipleChunks(t *testing.T) {
	const entries = 4
	const valueSize = 30 * 1024

	c := newTestClusterWithPrepare(t, 2, func(i int, dir string) {
		if i == 0 {
			seedSnapshotWAL(t, dir, entries, valueSize)
		}
	})

	waitFor(t, waitTimeout, "follower to install the chunked snapshot", func() bool {
		return c.snapshot(1).Snapshot.LastIncludedIndex >= entries
	})

	for keyIndex := 1; keyIndex <= entries; keyIndex++ {
		key := fmt.Sprintf("k-%d", keyIndex)
		value, ok := c.get(1, key)
		if !ok {
			t.Fatalf("follower is missing chunked snapshot key %q", key)
		}
		if len(value) != valueSize {
			t.Fatalf("follower value %q has length %d, want %d", key, len(value), valueSize)
		}
	}

	c.waitValue("after-snapshot", "live")
	c.waitCommitCaughtUp()
}
