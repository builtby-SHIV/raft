"use client";

import {
  Crown,
  Play,
  RotateCcw,
  Skull,
  Terminal,
} from "lucide-react";

import type { NodeView } from "@/lib/types";
import { nodeByTcpAddr } from "@/lib/nodes";
import { nodeReplicationState } from "@/lib/replication";
import {
  formatAgo,
  formatDuration,
  termColor,
  termSoftColor,
  truncate,
} from "@/lib/format";
import { cn } from "@/lib/cn";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";

interface NodeCardProps {
  view: NodeView;
  leaderId: number | null;
  leaderLastIndex: number;
  leaderCommitIndex: number;
  busy: string | null;
  now: number;
  onKill: (nodeId: number) => void;
  onRestart: (nodeId: number) => void;
  onLogs: (nodeId: number) => void;
}

function phaseLabel(phase: NodeView["process"]["phase"]): string {
  switch (phase) {
    case "running":
      return "live";
    case "starting":
      return "starting";
    case "stopping":
      return "stopping";
    case "crashed":
      return "crashed";
    default:
      return "stopped";
  }
}

function phaseDot(phase: NodeView["process"]["phase"]): string {
  switch (phase) {
    case "running":
      return "bg-green";
    case "starting":
      return "bg-yellow";
    case "stopping":
      return "bg-yellow";
    case "crashed":
      return "bg-red";
    default:
      return "bg-line-2";
  }
}

export function NodeCard({
  view,
  leaderId,
  leaderLastIndex,
  leaderCommitIndex,
  busy,
  now,
  onKill,
  onRestart,
  onLogs,
}: NodeCardProps) {
  const node = view.state?.node;
  const phase = view.process.phase;
  const alive = phase === "running" || phase === "starting";
  const replication = nodeReplicationState(
    view,
    leaderId,
    leaderLastIndex,
    leaderCommitIndex,
  );
  const role = node?.role ?? view.config.role;
  const isLeader = replication.isLeader;
  const { behind, uncommitted, inSync, lagging, snapshot, lastIndex, commitIndex } =
    replication;
  const entries = view.state?.log ?? [];
  const visibleEntries = entries.slice(-26);
  const killBusy = busy === `kill:${view.config.id}`;
  const restartBusy = busy === `restart:${view.config.id}`;
  const busyHere = killBusy || restartBusy;

  const cursors = view.state?.leader;
  const peers = node?.peers ?? [];

  return (
    <article
      id={`node-${view.config.name}`}
      className={cn(
        "group flex min-w-0 scroll-mt-20 flex-col gap-3 rounded-lg border bg-paper p-3.5 transition-[border-color,box-shadow,background-color] duration-150",
        isLeader
          ? "border-yellow/35 shadow-[0_0_0_1px_rgba(217,163,67,0.06)]"
          : "border-line",
        !alive && "bg-sidebar/40",
        "hover:border-line-2 hover:shadow-[0_4px_18px_rgba(0,0,0,0.35)]",
      )}
    >
      <header className="flex items-start justify-between gap-2">
        <div className="flex min-w-0 items-center gap-1.5">
          <span
            className={cn(
              "size-2 shrink-0 rounded-full",
              phaseDot(phase),
              alive && phase === "running" && "animate-pulse",
            )}
            aria-hidden
          />
          <h3 className="truncate font-mono text-[13px] font-semibold tracking-tight text-ink">
            {view.config.name}
          </h3>
          {isLeader ? (
            <Crown size={12} className="shrink-0 text-yellow" aria-label="Leader" />
          ) : null}
        </div>
        <div className="flex shrink-0 items-center gap-1">
          <Badge
            tone={isLeader ? "yellow" : role === "candidate" ? "pink" : "neutral"}
          >
            {role}
          </Badge>
          <span className="text-[9.5px] tracking-wide text-faint uppercase">
            {phaseLabel(phase)}
          </span>
        </div>
      </header>

      <div className="grid grid-cols-2 gap-1.5">
        {[
          { label: "Term", value: node?.term ?? "—" },
          { label: "Commit", value: node?.commitIndex ?? "—" },
          { label: "Last", value: node?.lastIndex ?? "—" },
          { label: "Keys", value: node?.kvCount ?? "—" },
        ].map((stat) => (
          <div
            key={stat.label}
            className="rounded-md bg-sidebar/80 px-2 py-1.5"
          >
            <span className="block text-[9.5px] font-medium tracking-wide text-faint uppercase">
              {stat.label}
            </span>
            <span className="block font-mono text-[15px] leading-5 text-ink tabular-nums">
              {stat.value}
            </span>
          </div>
        ))}
      </div>

      <div className="flex min-h-5 flex-wrap items-center justify-between gap-1.5 text-[11px] text-muted">
        {isLeader ? (
          <span className="inline-flex items-center gap-1.5">
            <span className="size-1.5 rounded-full bg-yellow" aria-hidden />
            leading term {node?.term ?? 0}
          </span>
        ) : leaderId && !alive ? (
          <span className="inline-flex items-center gap-1.5">
            <span className="size-1.5 rounded-full bg-red" aria-hidden />
            leader N{leaderId} · not running
          </span>
        ) : leaderId ? (
          <span className="inline-flex items-center gap-1.5">
            <span
              className={cn(
                "size-1.5 rounded-full",
                lagging ? "bg-yellow" : "bg-blue",
              )}
              aria-hidden
            />
            leader N{leaderId}
            <Badge tone={inSync ? "green" : "yellow"}>
              {inSync ? "in sync" : lagging ? `behind ${behind}` : "catching up"}
            </Badge>
            {snapshot.lastIncludedIndex > 0 ? (
              <Badge
                tone="neutral"
                title={`Snapshot covers entries through #${snapshot.lastIncludedIndex} (term ${snapshot.lastIncludedTerm})`}
              >
                snap #{snapshot.lastIncludedIndex}
              </Badge>
            ) : null}
          </span>
        ) : (
          <span className="inline-flex items-center gap-1.5">
            <span className="size-1.5 rounded-full bg-red" aria-hidden />
            no leader responding
          </span>
        )}
        {uncommitted > 0 ? (
          <Badge
            tone="yellow"
            title="Entries replicated locally but not committed by a quorum"
          >
            {uncommitted} uncommitted
          </Badge>
        ) : null}
      </div>

      <div
        className="flex h-2 items-stretch gap-px overflow-hidden rounded-sm"
        aria-label="Log entries colored by term"
      >
        {visibleEntries.length === 0 ? (
          <span className="my-auto text-[9.5px] tracking-wide text-faint uppercase">
            empty log
          </span>
        ) : (
          visibleEntries.map((entry) => (
            <span
              key={`${entry.index}-${entry.term}`}
              className={cn(
                "min-w-[2px] flex-1 rounded-[1px]",
                !entry.committed && "border border-dashed opacity-70",
              )}
              style={{
                background: entry.committed
                  ? termSoftColor(entry.term, 1)
                  : termSoftColor(entry.term, 0.45),
                borderColor: entry.committed
                  ? termColor(entry.term, 0.35)
                  : termColor(entry.term, 0.7),
              }}
              title={`#${entry.index} · term ${entry.term} · ${entry.command} ${entry.key}${
                entry.value ? ` = ${truncate(entry.value, 40)}` : ""
              }${entry.committed ? " · committed" : " · uncommitted"}`}
            />
          ))
        )}
        {entries.length > visibleEntries.length ? (
          <span
            className="my-auto shrink-0 pl-1 font-mono text-[8.5px] text-faint"
            title={`${entries.length} entries total`}
          >
            +{entries.length - visibleEntries.length}
          </span>
        ) : null}
      </div>

      {isLeader && peers.length > 0 ? (
        <div className="space-y-1.5 rounded-md border border-line bg-sidebar/40 p-2">
          <div className="flex items-center justify-between text-[9px] font-medium tracking-wide text-faint uppercase">
            <span>Replication</span>
            <span>match / next</span>
          </div>
          {peers.map((peer) => {
            const target = nodeByTcpAddr(peer);
            const match = cursors?.matchIndex[peer] ?? 0;
            const next = cursors?.nextIndex[peer] ?? 0;
            const inflight = cursors?.inflight[peer] ?? false;
            const pct =
              lastIndex > 0
                ? Math.max(0, Math.min(100, (match / lastIndex) * 100))
                : 100;
            return (
              <div className="flex items-center gap-1.5" key={peer}>
                <span className="w-6 shrink-0 font-mono text-[10px] text-ink-2">
                  {target ? target.name : peer}
                </span>
                <span className="h-1 flex-1 overflow-hidden rounded-full bg-line">
                  <span
                    className="block h-full rounded-full bg-blue transition-[width] duration-300"
                    style={{ width: `${pct}%` }}
                  />
                </span>
                <span className="w-9 shrink-0 text-right font-mono text-[9.5px] text-faint tabular-nums">
                  {match}/{next}
                </span>
                {inflight ? (
                  <span
                    className="size-1 shrink-0 animate-pulse rounded-full bg-yellow"
                    title="RPC in flight"
                  />
                ) : (
                  <span className="size-1 shrink-0" aria-hidden />
                )}
              </div>
            );
          })}
        </div>
      ) : null}

      {!alive ? (
        <div className="rounded-md border border-red/25 bg-red-soft px-2.5 py-2 text-[11px] leading-4">
          <div className="flex items-center justify-between gap-2 font-medium text-red-ink">
            <span>Process {phaseLabel(phase)}</span>
            {view.process.exitCode !== undefined &&
            view.process.exitCode !== null ? (
              <span className="font-mono text-[10px]">
                exit {view.process.exitCode}
              </span>
            ) : null}
          </div>
          {view.process.lastError ? (
            <p className="mt-1 break-words text-red-ink/85">
              {view.process.lastError}
            </p>
          ) : null}
          {view.process.logs.length > 0 ? (
            <div className="mt-1 space-y-0.5 font-mono text-[9.5px] text-red-ink/65">
              {view.process.logs.slice(-2).map((line, index) => (
                <p key={`${line.t}-${index}`} className="truncate">
                  {truncate(line.text, 70)}
                </p>
              ))}
            </div>
          ) : null}
          <p className="mt-1 text-[10px] text-red-ink/65">
            last seen{" "}
            {formatAgo(
              view.process.exitedAt ?? view.process.startedAt ?? 0,
              now,
            )}
          </p>
        </div>
      ) : null}

      {alive && view.error ? (
        <div className="rounded-md border border-yellow/25 bg-yellow-soft px-2.5 py-1.5 font-mono text-[10px] text-yellow-ink">
          state API unavailable: {view.error}
        </div>
      ) : null}

      <footer className="mt-auto flex items-center justify-between gap-2 pt-1">
        <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 font-mono text-[9.5px] text-faint">
          {alive ? (
            <>
              <span>pid {view.process.pid ?? "—"}</span>
              <span>{formatDuration(node?.uptimeMs ?? 0)}</span>
              <span>:{view.config.tcpPort}</span>
              {node?.votedFor && node.votedFor !== "0" ? (
                <span>vote {node.votedFor}</span>
              ) : null}
            </>
          ) : (
            <span>{view.state ? `last commit ${commitIndex}` : "no state"}</span>
          )}
        </div>
        <div className="flex shrink-0 items-center gap-0.5">
          {alive ? (
            <Button
              variant="ghost"
              size="iconSm"
              className="hover:bg-red-soft hover:text-red"
              title={`Kill ${view.config.name}`}
              aria-label={`Kill ${view.config.name}`}
              disabled={busyHere}
              onClick={() => onKill(view.config.id)}
            >
              <Skull size={13} />
            </Button>
          ) : (
            <Button
              variant="ghost"
              size="iconSm"
              className="hover:bg-green-soft hover:text-green"
              title={`Start ${view.config.name}`}
              aria-label={`Start ${view.config.name}`}
              disabled={busyHere}
              onClick={() => onRestart(view.config.id)}
            >
              <Play size={13} />
            </Button>
          )}
          <Button
            variant="ghost"
            size="iconSm"
            title={`Restart ${view.config.name}`}
            aria-label={`Restart ${view.config.name}`}
            disabled={busyHere || phase === "starting" || phase === "stopping"}
            onClick={() => onRestart(view.config.id)}
          >
            <RotateCcw size={13} className={restartBusy ? "animate-spin" : undefined} />
          </Button>
          <Button
            variant="ghost"
            size="iconSm"
            title={`${view.config.name} logs`}
            aria-label={`${view.config.name} logs`}
            onClick={() => onLogs(view.config.id)}
          >
            <Terminal size={13} />
          </Button>
        </div>
      </footer>
    </article>
  );
}
