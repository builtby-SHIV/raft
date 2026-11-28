"use client";

import { useMemo } from "react";

import { Crown, Database } from "lucide-react";

import type { NodeView } from "@/lib/types";
import { truncate } from "@/lib/format";
import { cn } from "@/lib/cn";
import { Badge } from "./ui/badge";
import { EmptyState, SectionHeading } from "./ui/section";

interface KeyValueMatrixProps {
  nodes: NodeView[];
  leaderId: number | null;
}

export function KeyValueMatrix({ nodes, leaderId }: KeyValueMatrixProps) {
  const orderedNodes = useMemo(
    () => [...nodes].sort((a, b) => a.config.id - b.config.id),
    [nodes],
  );

  const { keys, rows } = useMemo(() => {
    const keySet = new Set<string>();
    for (const view of orderedNodes) {
      for (const key of Object.keys(view.state?.kv ?? {})) {
        keySet.add(key);
      }
    }
    const sortedKeys = [...keySet].sort().slice(0, 40);
    const mapped = sortedKeys.map((key) => {
      const values = orderedNodes.map((view) => {
        const kv = view.state?.kv ?? {};
        return Object.prototype.hasOwnProperty.call(kv, key)
          ? kv[key]
          : undefined;
      });
      const present = values.filter(
        (value): value is string => value !== undefined,
      );
      const distinct = new Set(present);
      return {
        key,
        values,
        mismatch:
          distinct.size > 1 || present.length !== orderedNodes.length,
      };
    });
    return { keys: sortedKeys, rows: mapped };
  }, [orderedNodes]);

  return (
    <section
      id="state"
      aria-labelledby="kv-title"
      className="scroll-mt-20 overflow-hidden rounded-lg border border-line bg-paper"
    >
      <div className="flex flex-wrap items-start justify-between gap-3 p-4 sm:p-5">
        <SectionHeading
          id="kv-title"
          icon={<Database size={14} strokeWidth={1.9} />}
          title="State machine"
          description="Values applied from the committed log. Followers can lag behind the leader until the next AppendEntries batch."
        />
        <Badge tone="neutral">{keys.length} keys</Badge>
      </div>

      {keys.length === 0 ? (
        <div className="px-4 pb-4 sm:px-5 sm:pb-5">
          <EmptyState
            title="No committed keys"
            description="PUT a key and it will appear here after a majority acknowledges it."
          />
        </div>
      ) : (
        <div className="max-h-[360px] overflow-auto border-t border-line">
          <table
            aria-label="State machine values by node"
            className="w-full min-w-[720px] border-collapse text-left text-[12.5px]"
          >
            <thead className="sticky top-0 z-20 bg-sidebar">
              <tr className="text-[10.5px] text-muted">
                <th className="sticky left-0 z-30 min-w-[150px] bg-sidebar px-3 py-2 text-left font-medium">
                  Key
                </th>
                {orderedNodes.map((view) => {
                  const isLeader = view.config.id === leaderId;
                  return (
                    <th
                      key={view.config.id}
                      className="min-w-[118px] px-3 py-2 text-left font-medium"
                    >
                      <span className="flex items-center gap-1 text-[11px] text-ink-2">
                        {isLeader ? (
                          <Crown size={11} className="text-yellow" />
                        ) : null}
                        <span className="font-mono font-semibold">
                          {view.config.name}
                        </span>
                      </span>
                      <span className="mt-0.5 block font-mono text-[9.5px] font-normal text-faint">
                        {view.state?.node.kvCount ?? 0} keys
                      </span>
                    </th>
                  );
                })}
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr
                  key={row.key}
                  className={cn(
                    "group border-t border-line transition-colors hover:bg-sidebar/60",
                    row.mismatch && "bg-yellow-soft/20",
                  )}
                >
                  <td className="sticky left-0 z-10 bg-paper px-3 py-2 transition-colors group-hover:bg-sidebar">
                    <span className="font-mono text-[10.5px] text-ink">
                      {row.key}
                    </span>
                    {row.mismatch ? (
                      <Badge
                        tone="yellow"
                        className="ml-1.5"
                        title="Nodes disagree about this key"
                      >
                        diverged
                      </Badge>
                    ) : null}
                  </td>
                  {orderedNodes.map((view, index) => {
                    const value = row.values[index];
                    const leaderValue =
                      leaderId !== null
                        ? row.values[
                            orderedNodes.findIndex(
                              (candidate) =>
                                candidate.config.id === leaderId,
                            )
                          ]
                        : undefined;
                    const stale =
                      value !== undefined &&
                      leaderValue !== undefined &&
                      value !== leaderValue;
                    return (
                      <td
                        key={view.config.id}
                        className={cn(
                          "px-3 py-2 font-mono text-[10.5px]",
                          value === undefined
                            ? "text-faint"
                            : stale
                              ? "bg-yellow-soft/40 text-yellow-ink"
                              : "text-ink-2",
                        )}
                        title={value ?? "key not present"}
                      >
                        {value === undefined ? (
                          <span className="text-faint/70">∅</span>
                        ) : (
                          truncate(value, 18)
                        )}
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
