import { describe, expect, it } from "vitest";

import { summarizeReplication } from "@/lib/replication";
import { makeCluster, makeNodeView } from "./fixtures";

function clusterWithFollower(
  leaderIndex: number,
  followerIndex: number,
  followerCommit = followerIndex,
  phase: "running" | "starting" | "stopped" | "crashed" = "running",
) {
  return makeCluster(
    [
      makeNodeView({
        id: 1,
        role: "leader",
        lastIndex: leaderIndex,
        commitIndex: leaderIndex,
      }),
      makeNodeView({
        id: 2,
        phase,
        lastIndex: followerIndex,
        commitIndex: followerCommit,
      }),
    ],
    1,
  );
}

describe("lagging followers", () => {
  it("reports a follower that is behind the leader, then clears once it catches up", () => {
    const behind = summarizeReplication(clusterWithFollower(12, 8));

    expect(behind.lagging).toHaveLength(1);
    expect(behind.lagging[0].nodeId).toBe(2);
    expect(behind.lagging[0].behind).toBe(4);
    expect(behind.inSyncCount).toBe(0);
    expect(behind.maxLag).toBe(4);

    const caughtUp = summarizeReplication(clusterWithFollower(12, 12));

    expect(caughtUp.lagging).toHaveLength(0);
    expect(caughtUp.inSyncCount).toBe(1);
    expect(caughtUp.maxLag).toBe(0);
  });

  it("distinguishes an uncommitted follower from a lagging one", () => {
    const summary = summarizeReplication(
      clusterWithFollower(12, 12, 9),
    );
    const follower = summary.states.find((state) => state.nodeId === 2);

    expect(follower?.behind).toBe(0);
    expect(follower?.uncommitted).toBe(3);
    expect(follower?.lagging).toBe(false);
    expect(follower?.inSync).toBe(false);
    expect(summary.lagging).toHaveLength(0);
  });

  it("never counts the leader as lagging", () => {
    const summary = summarizeReplication(clusterWithFollower(12, 8));
    const leader = summary.states.find((state) => state.nodeId === 1);

    expect(leader?.isLeader).toBe(true);
    expect(leader?.behind).toBe(0);
    expect(leader?.lagging).toBe(false);
    expect(leader?.inSync).toBe(true);
  });

  it("ignores stopped followers when computing lag", () => {
    for (const phase of ["stopped", "crashed"] as const) {
      const summary = summarizeReplication(
        clusterWithFollower(12, 3, 3, phase),
      );

      expect(summary.lagging).toHaveLength(0);
      expect(summary.maxLag).toBe(0);
    }
  });

  it("counts a starting follower as alive", () => {
    const summary = summarizeReplication(
      clusterWithFollower(12, 10, 10, "starting"),
    );

    expect(summary.aliveCount).toBe(2);
    expect(summary.lagging).toHaveLength(1);
    expect(summary.lagging[0].behind).toBe(2);
  });
});
