"use client";

import { useCallback, useEffect, useRef, useState } from "react";

import { Loader2, TriangleAlert } from "lucide-react";

import type {
  ClusterView,
  CommandResult,
  ProcessLogLine,
  TimelineEvent,
} from "@/lib/types";
import { summarizeReplication } from "@/lib/replication";
import {
  collectBackendEvents,
  diffCluster,
  makeClientEvent,
  mergeTimeline,
} from "@/lib/timeline";
import { ClusterHeader } from "./cluster-header";
import { CommandPanel } from "./command-panel";
import { EventFeed } from "./event-feed";
import { KeyValueMatrix } from "./kv-matrix";
import { LogMatrix } from "./log-matrix";
import { LogModal } from "./log-modal";
import { NodeCard } from "./node-card";
import { TopBar } from "./top-bar";
import { Toast } from "./ui/toast";
import { Callout } from "./ui/section";

type HeaderAction =
  | "startAll"
  | "stopAll"
  | "restartAll"
  | "killLeader"
  | "wipe";

interface ToastState {
  id: number;
  kind: "ok" | "error" | "info";
  message: string;
}

const SEED_COLORS = ["teal", "amber", "pink", "violet", "sky"];

const HINTS = [
  {
    num: "01",
    title: "Seed entries",
    body: "Watch each PUT land in the log matrix, then turn solid once a quorum commits it.",
  },
  {
    num: "02",
    title: "Kill a follower",
    body: "Keep writing, then restart it — its column catches up from the leader's next AppendEntries.",
  },
  {
    num: "03",
    title: "Kill the leader",
    body: "The survivors time out, campaign in a higher term, and elect a replacement — writes resume on the new leader.",
  },
];

export function Dashboard() {
  const [cluster, setCluster] = useState<ClusterView | null>(null);
  const clusterRef = useRef<ClusterView | null>(null);
  const [timeline, setTimeline] = useState<TimelineEvent[]>([]);
  const [bootError, setBootError] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [toast, setToast] = useState<ToastState | null>(null);
  const [pendingOp, setPendingOp] = useState<"put" | "delete" | "get" | null>(
    null,
  );
  const [seeding, setSeeding] = useState(false);
  const [commandResult, setCommandResult] = useState<CommandResult | null>(null);
  const [logNodeId, setLogNodeId] = useState<number | null>(null);
  const [logLines, setLogLines] = useState<ProcessLogLine[]>([]);
  const [logsLoading, setLogsLoading] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const autoStartRef = useRef(false);

  const notify = useCallback(
    (kind: ToastState["kind"], message: string) => {
      setToast({ id: Date.now(), kind, message });
    },
    [],
  );

  const applyCluster = useCallback((next: ClusterView) => {
    const previous = clusterRef.current;
    clusterRef.current = next;
    setCluster(next);
    const backend = collectBackendEvents(next);
    const derived = diffCluster(previous, next);
    setTimeline((current) =>
      mergeTimeline(current, [...backend, ...derived]),
    );
  }, []);

  const refresh = useCallback(async () => {
    try {
      const response = await fetch("/api/cluster", { cache: "no-store" });
      if (!response.ok) {
        let message = `Cluster API returned ${response.status}`;
        try {
          const payload = (await response.json()) as { error?: string };
          if (payload.error) {
            message = payload.error;
          }
        } catch {
          // Keep the HTTP message.
        }
        throw new Error(message);
      }
      const data = (await response.json()) as ClusterView;
      applyCluster(data);
      setBootError(null);
    } catch (error) {
      setBootError(
        error instanceof Error ? error.message : "Could not reach the cluster API",
      );
    }
  }, [applyCluster]);

  const runAction = useCallback(
    async (
      action: string,
      nodeId?: number,
      options: { quiet?: boolean } = {},
    ) => {
      const busyKey = nodeId ? `${action}:${nodeId}` : action;
      setBusy(busyKey);
      try {
        const response = await fetch("/api/processes", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ action, nodeId }),
        });
        const payload = (await response.json()) as {
          error?: string;
          cluster?: ClusterView;
        };
        if (!response.ok) {
          throw new Error(payload.error ?? `Action failed (${response.status})`);
        }
        if (payload.cluster) {
          applyCluster(payload.cluster);
        }
        if (action === "wipe") {
          setTimeline([]);
          setCommandResult(null);
          setLogNodeId(null);
        }
        if (!options.quiet) {
          const labels: Record<string, string> = {
            startAll: "Starting five node processes…",
            stopAll: "All node processes stopped",
            restartAll: "Restarting the cluster…",
            killLeader: "Leader process killed",
            wipe: "Data wiped — cluster is stopped",
            kill: `N${nodeId} killed`,
            restart: `N${nodeId} restarted`,
            start: `N${nodeId} started`,
          };
          notify("info", labels[action] ?? `${action} complete`);
        }
      } catch (error) {
        const message =
          error instanceof Error ? error.message : "Process action failed";
        setBootError(message);
        notify("error", message);
      } finally {
        setBusy(null);
        void refresh();
      }
    },
    [applyCluster, notify, refresh],
  );

  // Poll every 750ms; a single-flight loop avoids overlapping requests.
  useEffect(() => {
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const tick = async () => {
      await refresh();
      if (!cancelled) {
        timer = setTimeout(tick, 750);
      }
    };
    void tick();
    return () => {
      cancelled = true;
      if (timer) {
        clearTimeout(timer);
      }
    };
  }, [refresh]);

  // Start the demo cluster on the first visit. The manager is idempotent, and
  // sessionStorage keeps an explicit stop from being undone by a refresh.
  useEffect(() => {
    if (!cluster || autoStartRef.current) {
      return;
    }
    autoStartRef.current = true;
    const anyActive = cluster.nodes.some(
      (node) =>
        node.process.phase !== "stopped" && node.process.phase !== "crashed",
    );
    if (anyActive) {
      return;
    }
    if (window.sessionStorage.getItem("raft-demo-autostart") === "done") {
      return;
    }
    window.sessionStorage.setItem("raft-demo-autostart", "done");
    void runAction("startAll", undefined, { quiet: true });
  }, [cluster, runAction]);

  useEffect(() => {
    if (!toast) {
      return;
    }
    const timer = setTimeout(() => setToast(null), 4500);
    return () => clearTimeout(timer);
  }, [toast]);

  // ⌘K / Ctrl+K jumps to the timeline search. This used to live in the
  // sidebar; it stays available now that the sidebar is gone.
  useEffect(() => {
    function onKey(event: KeyboardEvent) {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        document
          .getElementById("timeline")
          ?.scrollIntoView({ behavior: "smooth", block: "start" });
        window.setTimeout(() => {
          document.getElementById("event-search")?.focus();
        }, 320);
      }
    }
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const loadLogs = useCallback(async (nodeId: number) => {
    setLogsLoading(true);
    try {
      const response = await fetch("/api/processes", { cache: "no-store" });
      const payload = (await response.json()) as {
        processes?: Array<{ nodeId: number; logs: ProcessLogLine[] }>;
        error?: string;
      };
      const process = payload.processes?.find((item) => item.nodeId === nodeId);
      setLogLines(process?.logs ?? []);
    } catch {
      setLogLines([
        {
          t: Date.now(),
          stream: "stderr",
          text: "Could not load process logs from the Next.js server.",
        },
      ]);
    } finally {
      setLogsLoading(false);
    }
  }, []);

  useEffect(() => {
    if (logNodeId === null) {
      return;
    }
    void loadLogs(logNodeId);
    const timer = setInterval(() => {
      void loadLogs(logNodeId);
    }, 2000);
    return () => clearInterval(timer);
  }, [logNodeId, loadLogs]);

  const openLogs = useCallback((nodeId: number) => {
    setLogNodeId(nodeId);
  }, []);

  const handleHeaderAction = useCallback(
    (action: HeaderAction) => {
      if (action === "wipe") {
        const confirmed = window.confirm(
          "Stop all five nodes and delete their WAL, snapshots and config from data/? This cannot be undone.",
        );
        if (!confirmed) {
          return;
        }
      }
      void runAction(action);
    },
    [runAction],
  );

  const handleRestart = useCallback(
    (nodeId: number) => {
      const current = clusterRef.current?.nodes.find(
        (node) => node.config.id === nodeId,
      );
      const alive =
        current !== undefined &&
        (current.process.phase === "running" ||
          current.process.phase === "starting");
      void runAction(alive ? "restart" : "start", nodeId);
    },
    [runAction],
  );

  const handleKill = useCallback(
    (nodeId: number) => {
      void runAction("kill", nodeId);
    },
    [runAction],
  );

  const handleRefreshClick = useCallback(() => {
    setRefreshing(true);
    void refresh().finally(() => {
      window.setTimeout(() => setRefreshing(false), 400);
    });
  }, [refresh]);

  const sendCommand = useCallback(
    async (
      op: "put" | "delete" | "get",
      key: string,
      value: string,
      nodeId: number | null,
    ) => {
      setPendingOp(op);
      try {
        const response = await fetch("/api/command", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ op, key, value, nodeId }),
        });
        let payload: CommandResult & { error?: string };
        try {
          payload = (await response.json()) as CommandResult & {
            error?: string;
          };
        } catch {
          throw new Error(`Command endpoint returned ${response.status}`);
        }
        if (payload.error) {
          throw new Error(payload.error);
        }
        if (!response.ok && typeof payload.op !== "string") {
          throw new Error(`Command failed (${response.status})`);
        }
        setCommandResult(payload);

        const eventNode =
          payload.targetNodeId ??
          nodeId ??
          payload.results?.find((item) => item.status === 200)?.nodeId ??
          clusterRef.current?.leaderId ??
          0;
        const via = eventNode > 0 ? `N${eventNode}` : "the cluster";
        const label =
          op === "put"
            ? `PUT ${key}${value ? ` = ${value}` : ""}`
            : op === "delete"
              ? `DELETE ${key}`
              : `GET ${key}`;
        setTimeline((current) =>
          mergeTimeline(current, [
            makeClientEvent(
              eventNode,
              payload.ok
                ? `${label} accepted by ${via}`
                : `${label} rejected by ${via}`,
              payload.message,
              clusterRef.current?.term,
            ),
          ]),
        );
        notify(
          payload.ok ? "ok" : "error",
          payload.ok ? payload.message : `${via}: ${payload.message}`,
        );
        setTimeout(() => {
          void refresh();
        }, 150);
      } catch (error) {
        const message =
          error instanceof Error ? error.message : "Command failed";
        setCommandResult({
          ok: false,
          op,
          targetNodeId: nodeId ?? undefined,
          message,
        });
        notify("error", message);
      } finally {
        setPendingOp(null);
      }
    },
    [notify, refresh],
  );

  const seedEntries = useCallback(async () => {
    if (seeding) {
      return;
    }
    setSeeding(true);
    try {
      for (let index = 0; index < SEED_COLORS.length; index += 1) {
        await sendCommand(
          "put",
          `seed-${index + 1}`,
          SEED_COLORS[index],
          null,
        );
      }
    } finally {
      setSeeding(false);
    }
  }, [seeding, sendCommand]);

  const nodes = cluster?.nodes ?? [];
  const replication = summarizeReplication(cluster);
  const leaderId = replication.leaderId;
  const leaderLastIndex = replication.leaderLastIndex;
  const leaderCommitIndex = replication.leaderCommitIndex;
  const aliveCount = replication.aliveCount;
  const syncedCount = replication.inSyncCount;
  const now = cluster?.generatedAt ?? Date.now();
  const logView =
    cluster?.nodes.find((node) => node.config.id === logNodeId) ?? null;

  return (
    <div className="min-h-screen bg-paper">
      <TopBar
        cluster={cluster}
        refreshing={refreshing}
        onRefresh={handleRefreshClick}
      />

      <main className="mx-auto w-full max-w-[1240px] flex-1 px-4 pt-7 pb-14 sm:px-8">
          <ClusterHeader
            cluster={cluster}
            replication={replication}
            busy={busy}
            onAction={handleHeaderAction}
          />

          {bootError ? (
            <Callout
              tone="red"
              className="mt-5"
              icon={<TriangleAlert size={15} />}
            >
              <span className="font-medium">Cluster manager:</span> {bootError}
            </Callout>
          ) : null}

          <div className="mt-5 grid gap-2 sm:grid-cols-3">
            {HINTS.map((hint) => (
              <div
                key={hint.num}
                className="rounded-lg border border-line bg-sidebar/50 px-3.5 py-3"
              >
                <div className="flex items-center gap-2">
                  <span className="font-mono text-[10px] font-semibold text-faint">
                    {hint.num}
                  </span>
                  <span className="text-[12.5px] font-semibold text-ink">
                    {hint.title}
                  </span>
                </div>
                <p className="mt-1 text-[12px] leading-5 text-muted">
                  {hint.body}
                </p>
              </div>
            ))}
          </div>

          {!cluster && !bootError ? (
            <div className="mt-8 flex flex-col items-center justify-center gap-3 rounded-lg border border-dashed border-line-2 py-16">
              <Loader2
                size={18}
                className="animate-spin text-faint"
                aria-hidden
              />
              <p className="text-[13px] text-muted">
                Connecting to the process manager…
              </p>
            </div>
          ) : (
            <>
              <section
                id="cluster"
                aria-label="Cluster processes"
                className="mt-7 scroll-mt-20"
              >
                <div className="mb-2.5 flex items-end justify-between gap-3">
                  <h2 className="text-[15px] leading-6 font-semibold tracking-[-0.01em] text-ink">
                    Processes
                  </h2>
                  <span className="text-[11.5px] text-faint">
                    {aliveCount} of {nodes.length || 5} running · static
                    membership
                  </span>
                </div>
                <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-3">
                  {nodes.map((view) => (
                    <NodeCard
                      key={view.config.id}
                      view={view}
                      leaderId={leaderId}
                      leaderLastIndex={leaderLastIndex}
                      leaderCommitIndex={leaderCommitIndex}
                      busy={busy}
                      now={now}
                      onKill={handleKill}
                      onRestart={handleRestart}
                      onLogs={openLogs}
                    />
                  ))}
                </div>
              </section>

              <div className="mt-7 grid gap-5 xl:grid-cols-[minmax(0,1fr)_360px] xl:items-start">
                <div className="flex min-w-0 flex-col gap-5">
                  <CommandPanel
                    nodes={nodes.map((node) => node.config)}
                    leaderId={leaderId}
                    aliveCount={aliveCount}
                    pendingOp={pendingOp}
                    seeding={seeding}
                    result={commandResult}
                    onSend={sendCommand}
                    onSeed={seedEntries}
                  />
                  <LogMatrix
                    nodes={nodes}
                    leaderId={leaderId}
                    quorum={cluster?.quorum ?? 3}
                  />
                  <KeyValueMatrix nodes={nodes} leaderId={leaderId} />
                </div>
                <EventFeed
                  events={timeline}
                  onClear={() => setTimeline([])}
                />
              </div>
            </>
          )}

          <footer className="mt-10 flex flex-wrap items-center gap-x-4 gap-y-1 border-t border-line pt-4 font-mono text-[10.5px] text-faint">
            <span>5 processes · HTTP 8001–8005 · TCP 7001–7005</span>
            <span>on-disk WAL in ./data</span>
            <span className="ml-auto">/state polled every 750 ms</span>
          </footer>
        </main>

      <LogModal
        view={logView}
        lines={logLines}
        loading={logsLoading}
        onClose={() => setLogNodeId(null)}
        onRefresh={() => {
          if (logNodeId !== null) {
            void loadLogs(logNodeId);
          }
        }}
      />

      {toast ? (
        <Toast
          key={toast.id}
          kind={toast.kind}
          message={toast.message}
          onDismiss={() => setToast(null)}
        />
      ) : null}
    </div>
  );
}
