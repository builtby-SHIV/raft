import { describe, expect, it } from "vitest";

import {
  categorizeType,
  diffCluster,
  makeClientEvent,
  mergeTimeline,
} from "@/lib/timeline";
import type { TimelineEvent } from "@/lib/types";
import {
  makeCluster,
  makeLogEntry,
  makeNodeView,
  makeSnapshot,
} from "./fixtures";

function timelineEvent(
  id: string,
  time: number,
  overrides: Partial<TimelineEvent> = {},
): TimelineEvent {
  return {
    id,
    time,
    nodeId: 1,
    category: "replication",
    type: "log.appended",
    title: id,
    ...overrides,
  };
}

describe("timeline diffing", () => {
  it("maps backend event types to timeline categories", () => {
    expect(categorizeType("snapshot.installed")).toBe("replication");
    expect(categorizeType("commit.advance")).toBe("replication");
    expect(categorizeType("role.change")).toBe("election");
    expect(categorizeType("process.started")).toBe("lifecycle");
    expect(categorizeType("client.command")).toBe("client");
  });

  it("derives append and commit events from state changes", () => {
    const previous = makeCluster(
      [
        makeNodeView({
          id: 1,
          role: "leader",
          state: makeSnapshot({
            id: 1,
            role: "leader",
            lastIndex: 2,
            commitIndex: 2,
            log: [makeLogEntry(1), makeLogEntry(2)],
          }),
        }),
      ],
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
            lastIndex: 4,
            commitIndex: 3,
            log: [
              makeLogEntry(1),
              makeLogEntry(2),
              makeLogEntry(3),
              makeLogEntry(4),
            ],
          }),
        }),
      ],
      1,
    );

    const events = diffCluster(previous, next);

    const appended = events.find((event) => event.type === "log.appended");
    const committed = events.find((event) => event.type === "commit.advance");

    expect(appended?.title).toContain("appended 2 entries (last index 4)");
    expect(committed?.title).toContain("committed up to index 3");
    expect(committed?.detail).toBe("+1 entry");
  });

  it("derives election and lifecycle transitions", () => {
    const previous = makeCluster(
      [
        makeNodeView({
          id: 1,
          phase: "running",
          state: makeSnapshot({ id: 1, role: "follower", term: 1 }),
        }),
      ],
      null,
    );
    const next = makeCluster(
      [
        makeNodeView({
          id: 1,
          phase: "crashed",
          exitCode: 137,
          lastError: "killed by signal",
          state: makeSnapshot({ id: 1, role: "candidate", term: 2 }),
        }),
      ],
      null,
    );

    const events = diffCluster(previous, next);

    expect(
      events.find((event) => event.type === "role.change")?.title,
    ).toContain("now candidate in term 2");
    expect(events.find((event) => event.type === "process.crashed")?.title).toBe(
      "N1 crashed (exit 137)",
    );
  });

  it("returns no events for an unchanged cluster", () => {
    const make = () =>
      makeCluster(
        [
          makeNodeView({
            id: 1,
            role: "leader",
            state: makeSnapshot({
              id: 1,
              role: "leader",
              lastIndex: 3,
              commitIndex: 3,
            }),
          }),
        ],
        1,
      );

    expect(diffCluster(make(), make())).toHaveLength(0);
    expect(diffCluster(null, make())).toHaveLength(0);
  });

  it("merges timelines by id, newest first", () => {
    const older = timelineEvent("older", 100);
    const newer = timelineEvent("newer", 200);

    const merged = mergeTimeline([older], [newer]);

    expect(merged.map((event) => event.id)).toEqual(["newer", "older"]);
    expect(mergeTimeline(merged, [newer, older])).toBe(merged);
  });

  it("labels client events with the client category", () => {
    const event = makeClientEvent(2, "PUT alpha accepted by N2", "ok", 3);

    expect(event.category).toBe("client");
    expect(event.type).toBe("client.command");
    expect(event.nodeId).toBe(2);
    expect(event.term).toBe(3);
  });
});
