"use client";

import { useMemo, useState } from "react";

import {
  Activity,
  ArrowLeftRight,
  Circle,
  Play,
  Star,
} from "lucide-react";

import type { TimelineCategory, TimelineEvent } from "@/lib/types";
import { formatAgo, formatClock } from "@/lib/format";
import { cn } from "@/lib/cn";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import { EmptyState, SectionHeading } from "./ui/section";
import { SearchInput } from "./ui/search-input";
import { SegmentedToggleButton } from "./ui/segmented-toggle";

interface EventFeedProps {
  events: TimelineEvent[];
  onClear: () => void;
}

const FILTERS = [
  { id: "all", label: "All" },
  { id: "election", label: "Elect" },
  { id: "replication", label: "Repl" },
  { id: "client", label: "Client" },
  { id: "lifecycle", label: "Life" },
] as const;

const CATEGORY: Record<
  TimelineCategory,
  { icon: typeof Star; tone: string; badge: "pink" | "sky" | "yellow" | "green" }
> = {
  election: { icon: Star, tone: "bg-pink-soft text-pink-ink", badge: "pink" },
  replication: {
    icon: ArrowLeftRight,
    tone: "bg-sky-soft text-sky-ink",
    badge: "sky",
  },
  client: {
    icon: Play,
    tone: "bg-yellow-soft text-yellow-ink",
    badge: "yellow",
  },
  lifecycle: {
    icon: Circle,
    tone: "bg-green-soft text-green-ink",
    badge: "green",
  },
};

export function EventFeed({ events, onClear }: EventFeedProps) {
  const [filter, setFilter] = useState<"all" | TimelineCategory>("all");
  const [query, setQuery] = useState("");

  const counts = useMemo(() => {
    const result: Record<string, number> = { all: events.length };
    for (const event of events) {
      result[event.category] = (result[event.category] ?? 0) + 1;
    }
    return result;
  }, [events]);

  const visible = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return events
      .filter((event) => filter === "all" || event.category === filter)
      .filter((event) => {
        if (!needle) return true;
        return [
          event.title,
          event.detail ?? "",
          event.type,
          `n${event.nodeId}`,
          event.term !== undefined ? `term ${event.term}` : "",
        ]
          .join(" ")
          .toLowerCase()
          .includes(needle);
      })
      .slice(0, 120);
  }, [events, filter, query]);

  return (
    <aside
      id="timeline"
      aria-labelledby="events-title"
      className="scroll-mt-20 xl:sticky xl:top-[45px]"
    >
      <div className="flex max-h-[640px] flex-col overflow-hidden rounded-lg border border-line bg-paper xl:max-h-[calc(100vh-4.5rem)]">
        <div className="border-b border-line p-4">
          <div className="flex items-start justify-between gap-2">
            <SectionHeading
              id="events-title"
              icon={<Activity size={14} strokeWidth={1.9} />}
              title="Timeline"
              description="Node events plus state diffs, newest first."
            />
            <Button
              variant="ghost"
              size="sm"
              onClick={onClear}
              disabled={events.length === 0}
            >
              Clear
            </Button>
          </div>

          <SearchInput
            id="event-search"
            value={query}
            onChange={(value) => setQuery(value)}
            placeholder="Search events…"
            containerClassName="mt-3 w-full"
          />

          <SegmentedToggleButton
            options={FILTERS.map((item) => item.label)}
            defaultIndex={0}
            onChange={(index) => {
              const next = FILTERS[index]?.id ?? "all";
              setFilter(next);
            }}
            className="mt-2.5 w-full [&>button]:min-w-0 [&>button]:px-1.5"
          />
        </div>

        {visible.length === 0 ? (
          <div className="p-4">
            <EmptyState
              title={
                filter === "all" && !query
                  ? "Waiting for action"
                  : "No matching events"
              }
              description={
                filter === "election"
                  ? "This cluster runs with fixed roles, so N1 stays leader until its process stops."
                  : query
                    ? "Try a node name, event type, or a shorter search term."
                    : "Write an entry, kill a follower, or restart a process to see the timeline fill up."
              }
            />
          </div>
        ) : (
          <ol className="min-h-0 flex-1 divide-y divide-line overflow-y-auto">
            {visible.map((event) => {
              const meta = CATEGORY[event.category];
              const Icon = meta.icon;
              return (
                <li
                  key={event.id}
                  className="group flex gap-2.5 px-3 py-2.5 transition-colors hover:bg-sidebar/60"
                >
                  <span
                    className={cn(
                      "mt-0.5 flex size-6 shrink-0 items-center justify-center rounded-md",
                      meta.tone,
                    )}
                    aria-hidden
                  >
                    <Icon size={12} strokeWidth={2} />
                  </span>

                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-1.5 text-[10.5px] text-faint">
                      <span className="font-mono font-semibold text-ink-2">
                        N{event.nodeId}
                      </span>
                      <span className="rounded bg-sidebar px-1 py-0.5 font-mono text-[9.5px]">
                        {event.type}
                      </span>
                      {event.term !== undefined ? (
                        <Badge tone={meta.badge}>term {event.term}</Badge>
                      ) : null}
                      <span
                        className="ml-auto font-mono text-[9.5px]"
                        title={formatAgo(event.time)}
                      >
                        {formatClock(event.time)}
                      </span>
                    </div>
                    <p className="mt-0.5 text-[12.5px] leading-5 text-ink">
                      {event.title}
                    </p>
                    {event.detail ? (
                      <p className="mt-0.5 font-mono text-[10px] leading-4 break-words text-faint">
                        {event.detail}
                      </p>
                    ) : null}
                  </div>
                </li>
              );
            })}
          </ol>
        )}

        <div className="flex items-center justify-between gap-2 border-t border-line px-4 py-2 text-[10.5px] text-faint">
          <span>
            Showing {visible.length} of {events.length}
          </span>
          <span className="font-mono">/state · 750 ms</span>
        </div>
      </div>
    </aside>
  );
}
