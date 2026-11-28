import type {
  ClusterView,
  LeaderCursors,
  LogEntry,
  NodeInfo,
  NodeSnapshot,
  NodeView,
  ProcessPhase,
  SnapshotMeta,
} from "@/lib/types";

interface StateOptions {
  id?: number;
  role?: NodeInfo["role"];
  term?: number;
  commitIndex?: number;
  lastIndex?: number;
  appliedIndex?: number;
  snapshot?: Partial<SnapshotMeta>;
  leader?: LeaderCursors;
  log?: LogEntry[];
  kv?: Record<string, string>;
}

export function makeSnapshot(options: StateOptions = {}): NodeSnapshot {
  const id = options.id ?? 1;
  const term = options.term ?? 1;
  const lastIndex = options.lastIndex ?? 0;
  const commitIndex = options.commitIndex ?? 0;

  return {
    node: {
      id,
      instanceId: `instance-${id}`,
      role: options.role ?? "follower",
      term,
      votedFor: "0",
      leaderId: 0,
      commitIndex,
      appliedIndex: options.appliedIndex ?? commitIndex,
      lastIndex,
      lastTerm: term,
      httpAddr: `:${8000 + id}`,
      tcpAddr: `:${7000 + id}`,
      peers: [],
      uptimeMs: 1000,
      lastHeartbeatMs: 0,
      electionDeadlineMs: 0,
      electionTimeoutMs: 1500,
      kvCount: Object.keys(options.kv ?? {}).length,
    },
    leader: options.leader,
    log: options.log ?? [],
    kv: options.kv ?? {},
    snapshot: {
      lastIncludedIndex: options.snapshot?.lastIncludedIndex ?? 0,
      lastIncludedTerm: options.snapshot?.lastIncludedTerm ?? 0,
    },
    events: [],
  };
}

interface ViewOptions extends StateOptions {
  phase?: ProcessPhase;
  state?: NodeSnapshot | null;
  error?: string;
  pid?: number;
  exitCode?: number | null;
  lastError?: string;
  startedAt?: number;
  exitedAt?: number;
}

export function makeNodeView(options: ViewOptions = {}): NodeView {
  const id = options.id ?? 1;
  const state =
    options.state === undefined
      ? makeSnapshot({ ...options, id })
      : options.state;

  return {
    config: {
      id,
      name: `N${id}`,
      httpPort: 8000 + id,
      tcpPort: 7000 + id,
      role: state?.node.role === "leader" ? "leader" : "follower",
    },
    process: {
      nodeId: id,
      phase: options.phase ?? "running",
      pid: options.pid,
      exitCode: options.exitCode,
      lastError: options.lastError,
      startedAt: options.startedAt,
      exitedAt: options.exitedAt,
      logs: [],
    },
    state,
    error: options.error,
  };
}

export function makeCluster(
  nodes: NodeView[],
  leaderId: number | null,
  quorum = 3,
): ClusterView {
  return {
    nodes,
    leaderId,
    term: Math.max(...nodes.map((view) => view.state?.node.term ?? 0), 0),
    quorum,
    generatedAt: 1_700_000_000_000,
  };
}

export function makeLogEntry(
  index: number,
  overrides: Partial<LogEntry> = {},
): LogEntry {
  return {
    index,
    term: 1,
    command: "PUT",
    key: `key-${index}`,
    value: `value-${index}`,
    committed: true,
    ...overrides,
  };
}

export function makeLeaderCursors(
  overrides: Partial<LeaderCursors> = {},
): LeaderCursors {
  return {
    nextIndex: {},
    matchIndex: {},
    inflight: {},
    pendingIndexes: [],
    ...overrides,
  };
}
