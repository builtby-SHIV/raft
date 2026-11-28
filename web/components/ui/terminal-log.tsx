"use client";

import type { RefObject } from "react";

import { cn } from "@/lib/cn";
import { formatClock } from "@/lib/format";
import type { ProcessLogLine } from "@/lib/types";

// Terminal surface adapted from Opensource UI's TerminalLogCard: traffic
// lights, dark canvas, colored streams. Kept dark so process output reads as
// an instrument inside the otherwise paper-white workspace.
export function TerminalLog({
  title,
  status,
  lines,
  loading,
  bodyRef,
  className,
}: {
  title: string;
  status: string;
  lines: ProcessLogLine[];
  loading: boolean;
  bodyRef: RefObject<HTMLDivElement | null>;
  className?: string;
}) {
  return (
    <div
      data-slot="terminal-log"
      className={cn(
        "flex min-h-0 flex-1 flex-col overflow-hidden bg-[#0d0d0d] font-mono text-[11.5px] text-neutral-300",
        className,
      )}
    >
      <div className="flex items-center gap-2 border-b border-neutral-800 px-3 py-2">
        <div className="flex gap-1.5" aria-hidden>
          <span className="h-2.5 w-2.5 rounded-full bg-[#ff5f57]" />
          <span className="h-2.5 w-2.5 rounded-full bg-[#febc2e]" />
          <span className="h-2.5 w-2.5 rounded-full bg-[#28c840]" />
        </div>
        <span className="flex-1 truncate text-center text-[10px] text-neutral-500">
          {title}
        </span>
        <span className="truncate text-[9px] tracking-wide text-neutral-600 uppercase">
          {status}
        </span>
      </div>

      <div
        ref={bodyRef}
        className="min-h-0 flex-1 space-y-0.5 overflow-auto px-4 py-3 leading-relaxed"
      >
        {lines.length === 0 ? (
          <p className="py-10 text-center text-[10px] tracking-[0.14em] text-neutral-600 uppercase">
            {loading ? "loading process output…" : "No output captured yet."}
          </p>
        ) : (
          lines.map((line, index) => {
            const stderr = line.stream === "stderr";
            return (
              <div
                key={`${line.t}-${index}`}
                className="grid grid-cols-[54px_28px_minmax(0,1fr)] gap-2"
              >
                <span className="text-neutral-600">{formatClock(line.t)}</span>
                <span
                  className={cn(
                    "text-[9px] uppercase",
                    stderr ? "text-rose-400" : "text-emerald-500",
                  )}
                >
                  {stderr ? "err" : "out"}
                </span>
                <span
                  className={cn(
                    "break-words whitespace-pre-wrap",
                    stderr ? "text-rose-300" : "text-neutral-300",
                  )}
                >
                  {line.text}
                </span>
              </div>
            );
          })
        )}

        <p className="pt-1 text-neutral-600">
          <span className="text-emerald-500">$</span>
          <span className="ml-1 inline-block h-3 w-1.5 animate-pulse bg-emerald-400 align-middle" />
        </p>
      </div>

      <div className="border-t border-neutral-800/80 px-3 py-1.5 text-[9px] text-neutral-600">
        {lines.length} lines · auto-refresh every 2s · Esc to close
      </div>
    </div>
  );
}
