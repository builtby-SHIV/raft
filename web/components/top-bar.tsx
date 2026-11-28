"use client";

import { ChevronRight, RefreshCw } from "lucide-react";

import type { ClusterView } from "@/lib/types";
import { formatClock } from "@/lib/format";
import { Button } from "./ui/button";

export function TopBar({
  cluster,
  refreshing,
  onRefresh,
}: {
  cluster: ClusterView | null;
  refreshing: boolean;
  onRefresh: () => void;
}) {
  const alive =
    cluster?.nodes.filter(
      (node) =>
        node.process.phase === "running" || node.process.phase === "starting",
    ).length ?? 0;

  return (
    <div className="sticky top-0 z-30 flex h-11 shrink-0 items-center gap-2 border-b border-line bg-paper/85 px-4 backdrop-blur-md sm:px-6">
      <nav aria-label="Breadcrumb" className="min-w-0">
        <ol className="flex items-center gap-1 text-[12.5px] text-muted">
          <li className="hidden truncate sm:block">Raft</li>
          <li className="hidden sm:block" aria-hidden>
            <ChevronRight size={12} className="text-faint" />
          </li>
          <li className="truncate">Live Lab</li>
          <li aria-hidden>
            <ChevronRight size={12} className="text-faint" />
          </li>
          <li className="truncate font-medium text-ink">Dashboard</li>
        </ol>
      </nav>

      <div className="ml-auto flex items-center gap-2">
        <span className="hidden items-center gap-1.5 text-[11.5px] text-faint sm:flex">
          <span
            className={`size-1.5 rounded-full ${alive > 0 ? "bg-green" : "bg-line-2"}`}
            aria-hidden
          />
          {alive > 0 ? "Live" : "Offline"}
          {cluster ? (
            <>
              <span aria-hidden>·</span>
              <span className="font-mono">{formatClock(cluster.generatedAt)}</span>
            </>
          ) : null}
        </span>

        <Button
          variant="ghost"
          size="iconSm"
          onClick={onRefresh}
          aria-label="Refresh cluster state"
          title="Refresh cluster state"
        >
          <RefreshCw
            size={14}
            className={refreshing ? "animate-spin" : undefined}
          />
        </Button>
      </div>
    </div>
  );
}
