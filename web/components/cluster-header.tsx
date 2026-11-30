"use client";

import {
  Crown,
  Database,
  Hash,
  Layers,
  Loader2,
  Play,
  RotateCcw,
  Skull,
  Square,
  Trash2,
  Users,
  Wifi,
} from "lucide-react";

import type { ClusterView } from "@/lib/types";
import type { ReplicationSummary } from "@/lib/replication";
import { formatClock } from "@/lib/format";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import { Property } from "./ui/section";

interface ClusterHeaderProps {
  cluster: ClusterView | null;
  replication: ReplicationSummary;
  busy: string | null;
  onAction: (
    action: "startAll" | "stopAll" | "restartAll" | "killLeader" | "wipe",
  ) => void;
}

function ActionSpinner({ show }: { show: boolean }) {
  return show ? <Loader2 size={13} className="animate-spin" /> : null;
}

export function ClusterHeader({
  cluster,
  replication,
  busy,
  onAction,
}: ClusterHeaderProps) {
  const {
    leaderId,
    aliveCount,
    inSyncCount: syncedCount,
    lagging,
    maxLag,
    quorum,
    snapshotIndex,
    snapshotTerm,
  } = replication;
  const term = cluster?.term ?? 0;
  const total = cluster?.nodes.length ?? 5;
  const quorumOk = aliveCount >= quorum;
  const allBusy = busy !== null;
  const candidates =
    cluster?.nodes.filter(
      (view) => view.state?.node.role === "candidate",
    ) ?? [];
  const electing = leaderId === null && candidates.length > 0;

  return (
    <header id="overview" className="scroll-mt-20">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-start">
        <div className="flex size-14 shrink-0 items-center justify-center rounded-xl border border-line-2 bg-sidebar text-ink-2 shadow-[inset_0_1px_0_rgba(255,255,255,0.04)] sm:size-16">
          <Layers size={28} strokeWidth={1.6} aria-hidden />
        </div>

        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-2">
            <h1 className="text-[34px] leading-[1.12] font-bold tracking-[-0.025em] text-ink sm:text-[40px]">
              Raft Live Lab
            </h1>
            <Badge tone={quorumOk ? "green" : "red"}>
              {quorumOk ? "Quorum healthy" : "No quorum"}
            </Badge>
          </div>
          <p className="mt-1.5 max-w-[74ch] text-[14px] leading-6 text-muted">
            A real five-process Raft cluster. Watch it elect a leader, replicate
            entries to a quorum, and re-elect after you kill the leader — with no
            hidden state.
          </p>
        </div>
      </div>

      <div className="mt-5 flex flex-wrap items-center gap-x-5 gap-y-2.5">
        <Property icon={<Hash size={13} />} label="Term">
          <span className="tabular-nums">{term}</span>
        </Property>
        <Property icon={<Crown size={13} />} label="Leader">
          {leaderId ? (
            <Badge tone="yellow">N{leaderId}</Badge>
          ) : electing ? (
            <Badge tone="pink">
              electing
              {candidates.length > 1 ? ` (${candidates.length})` : "…"}
            </Badge>
          ) : (
            <span className="text-red">none</span>
          )}
        </Property>
        <Property icon={<Users size={13} />} label="Quorum">
          <span className="tabular-nums">
            {aliveCount}/{total}
          </span>
          <span className="ml-1 text-[11px] font-normal text-faint">
            need {quorum}
          </span>
        </Property>
        <Property icon={<Wifi size={13} />} label="In sync">
          <span className="tabular-nums">
            {leaderId ? syncedCount : "—"}
          </span>
          <span className="ml-1 text-[11px] font-normal text-faint">
            followers
          </span>
        </Property>
        <Property icon={<Wifi size={13} />} label="Lagging">
          {leaderId ? (
            lagging.length > 0 ? (
              <span className="tabular-nums text-yellow">
                {lagging.length}
                <span className="ml-1 text-[11px] font-normal text-faint">
                  max {maxLag}
                </span>
              </span>
            ) : (
              <span className="text-green">none</span>
            )
          ) : (
            <span className="text-faint">—</span>
          )}
        </Property>
        <Property icon={<Database size={13} />} label="Snapshot">
          {snapshotIndex > 0 ? (
            <span className="font-mono tabular-nums">
              #{snapshotIndex}
              <span className="ml-1 text-[11px] font-normal text-faint">
                term {snapshotTerm}
              </span>
            </span>
          ) : (
            <span className="text-faint">none</span>
          )}
        </Property>
      </div>

      <div className="mt-4 flex flex-wrap items-center gap-2 border-y border-line py-2">
        <Button
          variant="primary"
          size="sm"
          disabled={allBusy || aliveCount === total}
          onClick={() => onAction("startAll")}
          title="Build and start all five node processes"
        >
          <ActionSpinner show={busy === "startAll"} />
          {busy === "startAll" ? (
            "Starting…"
          ) : (
            <>
              <Play size={13} strokeWidth={2.2} />
              Start cluster
            </>
          )}
        </Button>

        <Button
          variant="secondary"
          size="sm"
          disabled={allBusy || aliveCount === total}
          onClick={() => onAction("restartAll")}
          title="Stop every process and start them again"
        >
          <RotateCcw
            size={13}
            className={busy === "restartAll" ? "animate-spin" : undefined}
          />
          Restart
        </Button>

        <Button
          variant="ghost"
          size="sm"
          disabled={allBusy || aliveCount === 0}
          onClick={() => onAction("stopAll")}
          title="Stop every node process"
        >
          <Square size={12} strokeWidth={2.2} />
          Stop
        </Button>

        <Button
          variant="dangerGhost"
          size="sm"
          disabled={allBusy || leaderId === null}
          onClick={() => onAction("killLeader")}
          title="Kill the process that currently believes it is the leader"
        >
          <Skull size={13} />
          Kill leader
        </Button>

        <Button
          variant="ghost"
          size="iconSm"
          disabled={allBusy}
          onClick={() => onAction("wipe")}
          title="Stop all nodes and delete their WAL / config data"
          aria-label="Wipe cluster data"
        >
          <Trash2 size={14} />
        </Button>

        <span className="ml-auto flex items-center gap-1.5 text-[11.5px] text-faint">
          <span
            className={`size-1.5 rounded-full ${aliveCount > 0 ? "bg-green" : "bg-line-2"}`}
            aria-hidden
          />
          {aliveCount > 0 ? "Live" : "Offline"}
          <span aria-hidden>·</span>
          <span>static membership</span>
          {cluster ? (
            <>
              <span aria-hidden>·</span>
              <span className="font-mono">polled {formatClock(cluster.generatedAt)}</span>
            </>
          ) : null}
        </span>
      </div>
    </header>
  );
}
