"use client";

import { useMemo } from "react";

import { Check, Crown, ListOrdered } from "lucide-react";

import type { LogEntry, NodeView } from "@/lib/types";
import { nodeReplicationState } from "@/lib/replication";
import { termColor, termSoftColor, truncate } from "@/lib/format";
import { cn } from "@/lib/cn";
import { EmptyState, SectionHeading } from "./ui/section";

interface LogMatrixProps {
  nodes: NodeView[];
  leaderId: number | null;
  quorum: number;
}

interface CellEntry {
  entry: LogEntry;
  nodeId: number;
}

export function LogMatrix({ nodes, leaderId, quorum }: LogMatrixProps) {
  const orderedNodes = useMemo(
    () => [...nodes].sort((a, b) => a.config.id - b.config.id),
    [nodes],
  );

  const {
    indexes,
    entryMap,
    terms,
    leaderCommit,
    leaderLastIndex,
  } = useMemo(() => {
    const map = new Map<number, Map<number, CellEntry>>();
    const indexSet = new Set<number>();
    const termSet = new Set<number>();

    for (const view of orderedNodes) {
      const nodeMap = new Map<number, CellEntry>();
      for (const entry of view.state?.log ?? []) {
        nodeMap.set(entry.index, { entry, nodeId: view.config.id });
        indexSet.add(entry.index);
        termSet.add(entry.term);
      }
      map.set(view.config.id, nodeMap);
    }

    const leaderView = orderedNodes.find(
      (view) => view.config.id === leaderId,
    );
    const commit =
      leaderView?.state?.node.commitIndex ??
      Math.max(
        0,
        ...orderedNodes.map((view) => view.state?.node.commitIndex ?? 0),
      );
    const last =
      leaderView?.state?.node.lastIndex ??
      Math.max(
        0,
        ...orderedNodes.map((view) => view.state?.node.lastIndex ?? 0),
      );

    return {
      indexes: [...indexSet].sort((a, b) => a - b).slice(-34),
      entryMap: map,
      terms: [...termSet].sort((a, b) => a - b),
      leaderCommit: commit,
      leaderLastIndex: last,
    };
  }, [orderedNodes, leaderId]);

  const termForIndex = (index: number): number | null => {
    for (const view of orderedNodes) {
      const cell = entryMap.get(view.config.id)?.get(index);
      if (cell) {
        return cell.entry.term;
      }
    }
    return null;
  };

  return (
    <section
      id="log"
      aria-labelledby="log-title"
      className="scroll-mt-20 overflow-hidden rounded-lg border border-line bg-paper"
    >
      <div className="flex flex-wrap items-start justify-between gap-3 p-4 sm:p-5">
        <SectionHeading
          id="log-title"
          icon={<ListOrdered size={14} strokeWidth={1.9} />}
          title="Replicated log"
          description="One row per log index, one column per process. A cell appears as soon as that node writes the entry to its WAL."
        />
        <div className="flex flex-wrap gap-1.5" aria-label="Term colors">
          {terms.length === 0 ? (
            <span className="text-[11px] text-faint">no terms yet</span>
          ) : (
            terms.map((term) => (
              <span
                key={term}
                className="rounded border px-1.5 py-0.5 font-mono text-[10px] font-medium"
                style={{
                  borderColor: termColor(term, 0.3),
                  background: termSoftColor(term, 1),
                  color: termColor(term, 1),
                }}
              >
                term {term}
              </span>
            ))
          )}
        </div>
      </div>

      {indexes.length === 0 ? (
        <div className="px-4 pb-4 sm:px-5 sm:pb-5">
          <EmptyState
            title="No entries yet"
            description="Send a PUT from the client console and watch it fan out across the columns."
          />
        </div>
      ) : (
        <>
          <div className="max-h-[520px] overflow-auto border-t border-line">
            <table
              aria-label="Replicated log by index and node"
              className="w-full min-w-[760px] border-collapse text-left text-[12.5px]"
            >
              <thead className="sticky top-0 z-20 bg-sidebar">
                <tr className="text-[10.5px] text-muted">
                  <th className="sticky left-0 z-30 w-16 min-w-16 bg-sidebar px-3 py-2 text-left font-medium">
                    Idx
                  </th>
                  <th className="w-14 px-2 py-2 text-left font-medium">Term</th>
                  {orderedNodes.map((view) => {
                    const node = view.state?.node;
                    const isLeader = view.config.id === leaderId;
                    const replication = nodeReplicationState(
                      view,
                      leaderId,
                      leaderLastIndex,
                      leaderCommit,
                    );
                    return (
                      <th
                        key={view.config.id}
                        className="min-w-[126px] px-3 py-2 text-left font-medium"
                      >
                        <span className="flex items-center gap-1 text-[11px] text-ink-2">
                          {isLeader ? (
                            <Crown size={11} className="text-yellow" />
                          ) : null}
                          <span className="font-mono font-semibold">
                            {view.config.name}
                          </span>
                          <span className="rounded bg-hover px-1 py-0.5 text-[9px] font-medium text-muted">
                            {node?.role ?? view.config.role}
                          </span>
                        </span>
                        <span className="mt-0.5 block font-mono text-[9.5px] font-normal text-faint">
                          commit {node?.commitIndex ?? "—"}
                          {!isLeader && replication.lagging ? (
                            <span className="ml-1 text-yellow">
                              lag {replication.behind}
                            </span>
                          ) : null}
                          {replication.snapshot.lastIncludedIndex > 0 ? (
                            <span
                              className="ml-1 text-faint"
                              title={`Snapshot through #${replication.snapshot.lastIncludedIndex} (term ${replication.snapshot.lastIncludedTerm})`}
                            >
                              snap #{replication.snapshot.lastIncludedIndex}
                            </span>
                          ) : null}
                        </span>
                      </th>
                    );
                  })}
                </tr>
              </thead>
              <tbody>
                {indexes.map((index) => {
                  const committed = index <= leaderCommit;
                  const rowTerm = termForIndex(index);
                  return (
                    <tr
                      key={index}
                      className="group border-t border-line transition-colors hover:bg-sidebar/60"
                    >
                      <td className="sticky left-0 z-10 bg-paper px-3 py-2 transition-colors group-hover:bg-sidebar">
                        <span className="font-mono text-[10.5px] text-ink-2">
                          #{index}
                        </span>
                        {committed ? (
                          <Check
                            size={11}
                            className="ml-1 inline text-green"
                            aria-label={`Committed by ${quorum} nodes`}
                          />
                        ) : (
                          <span
                            className="ml-1 text-[10px] text-faint"
                            title="Not committed yet"
                          >
                            ○
                          </span>
                        )}
                      </td>
                      <td className="px-2 py-2">
                        {rowTerm !== null ? (
                          <span
                            className="rounded px-1.5 py-0.5 font-mono text-[10px] font-medium"
                            style={{
                              background: termSoftColor(rowTerm, 1),
                              color: termColor(rowTerm, 1),
                            }}
                            title={`term ${rowTerm}`}
                          >
                            {rowTerm}
                          </span>
                        ) : (
                          <span className="text-faint">—</span>
                        )}
                      </td>
                      {orderedNodes.map((view) => {
                        const cell = entryMap.get(view.config.id)?.get(index);
                        if (!cell) {
                          return (
                            <td
                              key={view.config.id}
                              className="px-3 py-2 text-center text-[11px] text-faint/70"
                            >
                              <span title="This node does not have this entry">
                                —
                              </span>
                            </td>
                          );
                        }
                        const entry = cell.entry;
                        const cellCommitted =
                          entry.committed && index <= leaderCommit;
                        return (
                          <td
                            key={view.config.id}
                            className={cn(
                              "border-l-2 px-3 py-1.5",
                              !cellCommitted && "opacity-80",
                            )}
                            style={{
                              background: termSoftColor(
                                entry.term,
                                cellCommitted ? 0.95 : 0.5,
                              ),
                              borderLeftColor: termColor(entry.term, 0.55),
                            }}
                            title={`N${cell.nodeId} · #${entry.index} · term ${entry.term} · ${entry.command} ${entry.key}${
                              entry.value ? ` = ${entry.value}` : ""
                            }`}
                          >
                            <span className="mr-1 rounded bg-paper/70 px-1 py-0.5 text-[8.5px] font-semibold tracking-wide text-ink-2 uppercase">
                              {entry.command === "DELETE"
                                ? "DEL"
                                : entry.command === "PUT"
                                  ? "PUT"
                                  : entry.command}
                            </span>
                            <span className="font-mono text-[10.5px] text-ink">
                              {truncate(entry.key, 14)}
                            </span>
                            {entry.value ? (
                              <span className="ml-0.5 font-mono text-[10px] text-muted">
                                ={truncate(entry.value, 13)}
                              </span>
                            ) : null}
                          </td>
                        );
                      })}
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>

          <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 border-t border-line px-4 py-2.5 text-[10.5px] text-faint">
            <span className="inline-flex items-center gap-1.5">
              <i
                className="inline-block size-2.5 rounded-[2px]"
                style={{
                  background:
                    "linear-gradient(90deg, rgba(217,163,67,0.35), rgba(47,143,224,0.35))",
                }}
              />
              committed (index ≤ leader commit {leaderCommit})
            </span>
            <span className="inline-flex items-center gap-1.5">
              <i className="inline-block size-2.5 rounded-[2px] border border-dashed border-yellow bg-yellow-soft/60" />
              written but uncommitted
            </span>
            <span className="inline-flex items-center gap-1.5">
              <i className="inline-block size-2.5 rounded-[2px] border border-line-2 bg-paper" />
              missing on that node
            </span>
            <span className="ml-auto font-mono">quorum = {quorum}/5</span>
          </div>
        </>
      )}
    </section>
  );
}
