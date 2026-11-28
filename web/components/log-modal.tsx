"use client";

import { useEffect, useRef } from "react";

import { RefreshCw, Terminal, X } from "lucide-react";

import type { NodeView, ProcessLogLine } from "@/lib/types";
import { Button } from "./ui/button";
import { Badge } from "./ui/badge";
import { TerminalLog } from "./ui/terminal-log";

interface LogModalProps {
  view: NodeView | null;
  lines: ProcessLogLine[];
  loading: boolean;
  onClose: () => void;
  onRefresh: () => void;
}

export function LogModal({
  view,
  lines,
  loading,
  onClose,
  onRefresh,
}: LogModalProps) {
  const scrollRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    function onKey(event: KeyboardEvent) {
      if (event.key === "Escape") {
        onClose();
      }
    }
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  useEffect(() => {
    if (scrollRef.current) {
      scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
    }
  }, [lines]);

  useEffect(() => {
    if (!view) return;
    const previous = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    return () => {
      document.body.style.overflow = previous;
    };
  }, [view]);

  if (!view) {
    return null;
  }

  return (
    <div
      className="animate-fade-in fixed inset-0 z-50 flex items-center justify-center bg-[rgba(0,0,0,0.55)] p-4 backdrop-blur-[2px]"
      role="presentation"
      onClick={onClose}
    >
      <div
        className="animate-dialog-in flex h-[min(720px,calc(100vh-3rem))] w-[min(980px,calc(100vw-2rem))] flex-col overflow-hidden rounded-xl border border-line bg-paper shadow-[0_24px_80px_-16px_rgba(0,0,0,0.7)]"
        role="dialog"
        aria-modal="true"
        aria-label={`${view.config.name} process logs`}
        onClick={(event) => event.stopPropagation()}
      >
        <header className="flex flex-wrap items-start justify-between gap-3 border-b border-line px-4 py-3">
          <div className="flex min-w-0 items-start gap-2.5">
            <span className="mt-0.5 flex size-7 shrink-0 items-center justify-center rounded-md bg-sidebar text-ink-2">
              <Terminal size={15} strokeWidth={1.9} aria-hidden />
            </span>
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="font-mono text-[14px] font-semibold text-ink">
                  {view.config.name} process
                </h2>
                <Badge
                  tone={
                    view.process.phase === "crashed"
                      ? "red"
                      : view.process.phase === "running"
                        ? "green"
                        : "neutral"
                  }
                >
                  {view.process.phase}
                </Badge>
                <span className="font-mono text-[10.5px] text-faint">
                  pid {view.process.pid ?? "—"} · tcp :{view.config.tcpPort}
                </span>
              </div>
              <p className="mt-1 truncate font-mono text-[10.5px] text-muted">
                raftnode -id {view.config.id} -http :{view.config.httpPort} -tcp
                :{view.config.tcpPort} -role {view.config.role}
              </p>
            </div>
          </div>

          <div className="flex shrink-0 items-center gap-1.5">
            {view.state ? (
              <span className="mr-1 hidden font-mono text-[10px] text-faint sm:inline">
                term {view.state.node.term} · commit{" "}
                {view.state.node.commitIndex} · last {view.state.node.lastIndex}
              </span>
            ) : null}
            <Button
              variant="secondary"
              size="sm"
              onClick={onRefresh}
              disabled={loading}
            >
              <RefreshCw
                size={13}
                className={loading ? "animate-spin" : undefined}
              />
              Refresh
            </Button>
            <Button
              variant="ghost"
              size="iconSm"
              onClick={onClose}
              aria-label="Close logs"
            >
              <X size={15} />
            </Button>
          </div>
        </header>

        <TerminalLog
          title={`${view.config.name.toLowerCase()} · stdout / stderr`}
          status={view.process.phase}
          lines={lines}
          loading={loading}
          bodyRef={scrollRef}
        />
      </div>
    </div>
  );
}
