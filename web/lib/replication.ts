import type { ClusterView, NodeView, SnapshotMeta } from "./types";

export interface NodeReplicationState {
  nodeId: number;
  name: string;
  role: NodeView["config"]["role"] | "candidate" | "unknown";
  isLeader: boolean;
  alive: boolean;
  reachable: boolean;
  lastIndex: number;
  commitIndex: number;
  behind: number;
  uncommitted: number;
  inSync: boolean;
  lagging: boolean;
  snapshot: SnapshotMeta;
  snapshotCovered: boolean;
  matchIndex?: number;
  nextIndex?: number;
  inflight?: boolean;
}

export interface ReplicationSummary {
  leaderId: number | null;
  leaderLastIndex: number;
  leaderCommitIndex: number;
  quorum: number;
  aliveCount: number;
  followerCount: number;
  inSyncCount: number;
  lagging: NodeReplicationState[];
  maxLag: number;
  snapshotIndex: number;
  snapshotTerm: number;
  snapshotNodes: number;
  states: NodeReplicationState[];
}

const EMPTY_SNAPSHOT: SnapshotMeta = {
  lastIncludedIndex: 0,
  lastIncludedTerm: 0,
};

function isAlive(view: NodeView): boolean {
  return (
    view.process.phase === "running" || view.process.phase === "starting"
  );
}

function peerAddressFor(view: NodeView): string {
  return `:${view.config.tcpPort}`;
}

function cursorFor(
  leaderView: NodeView | undefined,
  view: NodeView,
): { matchIndex?: number; nextIndex?: number; inflight?: boolean } {
  const leader = leaderView?.state?.leader;
  if (!leader || leaderView?.config.id === view.config.id) {
    return {};
  }

  const wanted = peerAddressFor(view);
  const port = `:${view.config.tcpPort}`;
  const findKey = (record: Record<string, number | boolean>) =>
    Object.keys(record).find(
      (key) => key === wanted || key.endsWith(port),
    );

  const matchKey = findKey(leader.matchIndex);
  const nextKey = findKey(leader.nextIndex);
  const inflightKey = findKey(leader.inflight);

  return {
    matchIndex: matchKey ? leader.matchIndex[matchKey] : undefined,
    nextIndex: nextKey ? leader.nextIndex[nextKey] : undefined,
    inflight: inflightKey ? leader.inflight[inflightKey] : undefined,
  };
}

export function nodeReplicationState(
  view: NodeView,
  leaderId: number | null,
  leaderLastIndex: number,
  leaderCommitIndex: number,
  leaderView?: NodeView,
): NodeReplicationState {
  const info = view.state?.node;
  const snapshot = view.state?.snapshot ?? EMPTY_SNAPSHOT;
  const lastIndex = info?.lastIndex ?? 0;
  const commitIndex = info?.commitIndex ?? 0;
  const isLeader = view.config.id === leaderId || info?.role === "leader";
  const alive = isAlive(view);
  const reachable = view.state !== null;
  const behind = Math.max(0, leaderLastIndex - lastIndex);
  const uncommitted = Math.max(0, lastIndex - commitIndex);

  return {
    nodeId: view.config.id,
    name: view.config.name,
    role: info?.role ?? view.config.role,
    isLeader,
    alive,
    reachable,
    lastIndex,
    commitIndex,
    behind,
    uncommitted,
    inSync:
      reachable &&
      alive &&
      lastIndex >= leaderLastIndex &&
      commitIndex >= leaderCommitIndex,
    lagging:
      !isLeader &&
      leaderId !== null &&
      alive &&
      reachable &&
      behind > 0,
    snapshot,
    snapshotCovered: snapshot.lastIncludedIndex > 0,
    ...cursorFor(leaderView, view),
  };
}

export function summarizeReplication(
  cluster: ClusterView | null,
): ReplicationSummary {
  const nodes = cluster?.nodes ?? [];
  const leaderView =
    nodes.find((view) => view.config.id === cluster?.leaderId) ??
    nodes.find((view) => view.state?.node.role === "leader");
  const leaderId = cluster?.leaderId ?? leaderView?.config.id ?? null;
  const leaderLastIndex = leaderView?.state?.node.lastIndex ?? 0;
  const leaderCommitIndex = leaderView?.state?.node.commitIndex ?? 0;

  const states = nodes.map((view) =>
    nodeReplicationState(
      view,
      leaderId,
      leaderLastIndex,
      leaderCommitIndex,
      leaderView,
    ),
  );
  const followers = states.filter((state) => !state.isLeader);
  const lagging = followers.filter((state) => state.lagging);
  const snapshotStates = states.filter((state) => state.snapshotCovered);
  const snapshotLeader = snapshotStates.reduce<NodeReplicationState | null>(
    (best, state) =>
      best === null ||
      state.snapshot.lastIncludedIndex > best.snapshot.lastIncludedIndex
        ? state
        : best,
    null,
  );

  return {
    leaderId,
    leaderLastIndex,
    leaderCommitIndex,
    quorum: cluster?.quorum ?? 3,
    aliveCount: states.filter((state) => state.alive).length,
    followerCount: followers.length,
    inSyncCount: followers.filter((state) => state.inSync).length,
    lagging,
    maxLag: lagging.reduce((max, state) => Math.max(max, state.behind), 0),
    snapshotIndex: snapshotLeader?.snapshot.lastIncludedIndex ?? 0,
    snapshotTerm: snapshotLeader?.snapshot.lastIncludedTerm ?? 0,
    snapshotNodes: snapshotStates.length,
    states,
  };
}
