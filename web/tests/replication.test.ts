import { describe, expect, it } from "vitest";

import {
  nodeReplicationState,
  summarizeReplication,
} from "@/lib/replication";
import {
  makeCluster,
  makeLeaderCursors,
  makeNodeView,
} from "./fixtures";

describe("replication summary", () => {
  it("classifies the leader, in-sync followers, and lagging followers", () => {
    const leader = makeNodeView({
      id: 1,
      role: "leader",
      lastIndex: 10,
      commitIndex: 9,
      snapshot: { lastIncludedIndex: 6, lastIncludedTerm: 2 },
      leader: makeLeaderCursors({
        matchIndex: { "127.0.0.1:7002": 10, "127.0.0.1:7003": 7 },
        nextIndex: { "127.0.0.1:7002": 11, "127.0.0.1:7003": 8 },
        inflight: { "127.0.0.1:7002": true, "127.0.0.1:7003": false },
      }),
    });
    const followerA = makeNodeView({ id: 2, lastIndex: 10, commitIndex: 9 });
    const followerB = makeNodeView({ id: 3, lastIndex: 7, commitIndex: 6 });

    const summary = summarizeReplication(
      makeCluster([leader, followerA, followerB], 1),
    );

    expect(summary.leaderId).toBe(1);
    expect(summary.leaderLastIndex).toBe(10);
    expect(summary.leaderCommitIndex).toBe(9);
    expect(summary.followerCount).toBe(2);
    expect(summary.inSyncCount).toBe(1);
    expect(summary.lagging).toHaveLength(1);
    expect(summary.lagging[0].nodeId).toBe(3);
    expect(summary.maxLag).toBe(3);
    expect(summary.aliveCount).toBe(3);
    expect(summary.snapshotIndex).toBe(6);
    expect(summary.snapshotTerm).toBe(2);
    expect(summary.snapshotNodes).toBe(1);
  });

  it("matches leader cursors by full address or by port suffix", () => {
    const leader = makeNodeView({
      id: 1,
      role: "leader",
      lastIndex: 9,
      commitIndex: 9,
      leader: makeLeaderCursors({
        matchIndex: { ":7002": 9, "localhost:7003": 5 },
        nextIndex: { ":7002": 10, "localhost:7003": 6 },
        inflight: { ":7002": false, "localhost:7003": true },
      }),
    });
    const followerA = makeNodeView({ id: 2, lastIndex: 9, commitIndex: 9 });
    const followerB = makeNodeView({ id: 3, lastIndex: 5, commitIndex: 5 });

    const summary = summarizeReplication(
      makeCluster([leader, followerA, followerB], 1),
    );

    const stateA = summary.states.find((state) => state.nodeId === 2);
    const stateB = summary.states.find((state) => state.nodeId === 3);

    expect(stateA).toMatchObject({
      matchIndex: 9,
      nextIndex: 10,
      inflight: false,
      inSync: true,
      lagging: false,
    });
    expect(stateB).toMatchObject({
      matchIndex: 5,
      nextIndex: 6,
      inflight: true,
      inSync: false,
      lagging: true,
      behind: 4,
    });
  });

  it("treats an unreachable node as alive-but-unsynced without calling it lagging", () => {
    const leader = makeNodeView({ id: 1, role: "leader", lastIndex: 5, commitIndex: 5 });
    const unreachable = makeNodeView({
      id: 2,
      phase: "running",
      state: null,
      error: "unreachable",
    });

    const state = nodeReplicationState(unreachable, 1, 5, 5, leader);

    expect(state.reachable).toBe(false);
    expect(state.alive).toBe(true);
    expect(state.behind).toBe(5);
    expect(state.inSync).toBe(false);
    expect(state.lagging).toBe(false);
  });

  it("does not elect a leader when every node is down", () => {
    const summary = summarizeReplication(
      makeCluster(
        [
          makeNodeView({ id: 1, phase: "stopped", state: null }),
          makeNodeView({ id: 2, phase: "crashed", state: null }),
        ],
        null,
      ),
    );

    expect(summary.leaderId).toBeNull();
    expect(summary.leaderLastIndex).toBe(0);
    expect(summary.aliveCount).toBe(0);
    expect(summary.lagging).toHaveLength(0);
  });
});
