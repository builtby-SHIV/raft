import { describe, expect, it } from "vitest";

import {
  nodeReplicationState,
  summarizeReplication,
} from "@/lib/replication";
import { diffCluster, mergeTimeline } from "@/lib/timeline";
import {
  makeCluster,
  makeNodeView,
  makeSnapshot,
} from "./fixtures";

describe("snapshots", () => {
  it("summarizes the furthest snapshot in the cluster", () => {
    const leader = makeNodeView({
      id: 1,
      role: "leader",
      lastIndex: 10,
      commitIndex: 10,
      snapshot: { lastIncludedIndex: 6, lastIncludedTerm: 2 },
    });
    const followerA = makeNodeView({
      id: 2,
      lastIndex: 10,
      commitIndex: 10,
      snapshot: { lastIncludedIndex: 8, lastIncludedTerm: 3 },
    });
    const followerB = makeNodeView({ id: 3, lastIndex: 10, commitIndex: 10 });

    const summary = summarizeReplication(
      makeCluster([leader, followerA, followerB], 1),
    );

    expect(summary.snapshotIndex).toBe(8);
    expect(summary.snapshotTerm).toBe(3);
    expect(summary.snapshotNodes).toBe(2);
    expect(
      summary.states.find((state) => state.nodeId === 2)?.snapshotCovered,
    ).toBe(true);
    expect(
      summary.states.find((state) => state.nodeId === 3)?.snapshotCovered,
    ).toBe(false);
  });

  it("exposes snapshot coverage on a single node", () => {
    const view = makeNodeView({
      id: 4,
      lastIndex: 9,
      commitIndex: 9,
      snapshot: { lastIncludedIndex: 7, lastIncludedTerm: 2 },
    });

    const state = nodeReplicationState(view, 4, 9, 9);

    expect(state.snapshot).toEqual({
      lastIncludedIndex: 7,
      lastIncludedTerm: 2,
    });
    expect(state.snapshotCovered).toBe(true);
    expect(state.behind).toBe(0);
  });

  it("emits a snapshot event when the snapshot boundary advances", () => {
    const previous = makeCluster(
      [
        makeNodeView({
          id: 1,
          role: "follower",
          state: makeSnapshot({
            id: 1,
            role: "follower",
            lastIndex: 6,
            commitIndex: 6,
            snapshot: { lastIncludedIndex: 4, lastIncludedTerm: 1 },
          }),
        }),
      ],
      1,
    );
    const next = makeCluster(
      [
        makeNodeView({
          id: 1,
          role: "follower",
          state: makeSnapshot({
            id: 1,
            role: "follower",
            lastIndex: 10,
            commitIndex: 10,
            snapshot: { lastIncludedIndex: 8, lastIncludedTerm: 2 },
          }),
        }),
      ],
      1,
    );

    const snapshotEvent = diffCluster(previous, next).find(
      (event) => event.type === "snapshot.installed",
    );

    expect(snapshotEvent).toBeDefined();
    expect(snapshotEvent?.category).toBe("replication");
    expect(snapshotEvent?.title).toContain("installed snapshot through index 8");
    expect(snapshotEvent?.detail).toContain("term 2");
    expect(snapshotEvent?.term).toBe(2);
  });

  it("calls the first snapshot a creation and keeps the event id stable", () => {
    const previous = makeCluster(
      [makeNodeView({ id: 1, role: "leader", lastIndex: 3, commitIndex: 3 })],
      1,
    );
    const next = makeCluster(
      [
        makeNodeView({
          id: 1,
          role: "leader",
          state: makeSnapshot({
            id: 1,
            role: "leader",
            lastIndex: 8,
            commitIndex: 8,
            snapshot: { lastIncludedIndex: 5, lastIncludedTerm: 2 },
          }),
        }),
      ],
      1,
    );

    const first = diffCluster(previous, next).find(
      (event) => event.type === "snapshot.installed",
    );
    const second = diffCluster(previous, next).find(
      (event) => event.type === "snapshot.installed",
    );

    expect(first?.title).toContain("created snapshot through index 5");
    expect(first?.id).toBe(second?.id);
  });

  it("does not emit a snapshot event when the boundary is unchanged", () => {
    const make = () =>
      makeCluster(
        [
          makeNodeView({
            id: 1,
            role: "leader",
            state: makeSnapshot({
              id: 1,
              role: "leader",
              lastIndex: 8,
              commitIndex: 8,
              snapshot: { lastIncludedIndex: 5, lastIncludedTerm: 2 },
            }),
          }),
        ],
        1,
      );

    expect(diffCluster(make(), make())).toHaveLength(0);
  });

  it("deduplicates repeated snapshot events in the timeline", () => {
    const previous = makeCluster(
      [makeNodeView({ id: 1, role: "leader", lastIndex: 3, commitIndex: 3 })],
      1,
    );
    const next = makeCluster(
      [
        makeNodeView({
          id: 1,
          role: "leader",
          state: makeSnapshot({
            id: 1,
            role: "leader",
            lastIndex: 8,
            commitIndex: 8,
            snapshot: { lastIncludedIndex: 5, lastIncludedTerm: 2 },
          }),
        }),
      ],
      1,
    );

    const events = diffCluster(previous, next);
    const merged = mergeTimeline(mergeTimeline([], events), events);

    expect(merged).toHaveLength(events.length);
    expect(
      merged.filter((event) => event.type === "snapshot.installed"),
    ).toHaveLength(1);
  });
});
