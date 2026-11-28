"use client";

import { useMemo, useState, type FormEvent } from "react";

import { CheckCircle2, Database, Plus, Terminal, Trash2, XCircle } from "lucide-react";

import type { CommandResult } from "@/lib/types";
import type { NodeConfig } from "@/lib/nodes";
import { truncate } from "@/lib/format";
import { cn } from "@/lib/cn";
import { Badge } from "./ui/badge";
import { Button } from "./ui/button";
import { SectionHeading } from "./ui/section";
import { SelectFieldInput } from "./ui/select-field";
import { TextFieldInput } from "./ui/text-field";

interface CommandPanelProps {
  nodes: NodeConfig[];
  leaderId: number | null;
  aliveCount: number;
  pendingOp: "put" | "delete" | "get" | null;
  seeding: boolean;
  result: CommandResult | null;
  onSend: (
    op: "put" | "delete" | "get",
    key: string,
    value: string,
    nodeId: number | null,
  ) => void;
  onSeed: () => void;
}

export function CommandPanel({
  nodes,
  leaderId,
  aliveCount,
  pendingOp,
  seeding,
  result,
  onSend,
  onSeed,
}: CommandPanelProps) {
  const [key, setKey] = useState("color");
  const [value, setValue] = useState("blue");
  const [target, setTarget] = useState("auto");

  const targetNodeId = useMemo(() => {
    if (target === "auto") {
      return null;
    }
    const parsed = Number(target);
    return Number.isFinite(parsed) ? parsed : null;
  }, [target]);

  const targetOptions = useMemo(
    () => [
      {
        value: "auto",
        label: `Auto → leader${leaderId ? ` (N${leaderId})` : ""}`,
      },
      ...nodes.map((node) => ({
        value: String(node.id),
        label: `N${node.id} · ${node.id === leaderId ? "leader" : "follower"}`,
      })),
    ],
    [leaderId, nodes],
  );

  const writeBusy = pendingOp === "put" || pendingOp === "delete";
  const getBusy = pendingOp === "get";
  const disabled = aliveCount === 0 || pendingOp !== null;

  function submit(op: "put" | "delete" | "get") {
    const trimmedKey = key.trim();
    if (!trimmedKey) {
      return;
    }
    onSend(op, trimmedKey, value, targetNodeId);
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    submit("put");
  }

  return (
    <section
      id="console"
      aria-labelledby="command-title"
      className="scroll-mt-20 rounded-lg border border-line bg-paper p-4 sm:p-5"
    >
      <SectionHeading
        id="command-title"
        icon={<Terminal size={14} strokeWidth={1.9} />}
        title="Client console"
        description="Writes go through the leader. Reads are served locally by every node."
        action={
          <Button
            variant="secondary"
            size="sm"
            onClick={onSeed}
            disabled={disabled || seeding}
            title="Append five demo entries in sequence"
          >
            <Plus size={13} />
            {seeding ? "Seeding…" : "Seed 5 entries"}
          </Button>
        }
      />

      <form
        className="mt-4 grid gap-3 sm:grid-cols-2 lg:grid-cols-[minmax(0,1fr)_minmax(0,1.2fr)_220px_auto] lg:items-end"
        onSubmit={handleSubmit}
      >
        <TextFieldInput
          label="Key"
          value={key}
          onChange={(event) => setKey(event.target.value)}
          placeholder="color"
          spellCheck={false}
          autoComplete="off"
          className="font-mono"
        />
        <TextFieldInput
          label="Value"
          value={value}
          onChange={(event) => setValue(event.target.value)}
          placeholder="not used for delete / get"
          spellCheck={false}
          autoComplete="off"
          className="font-mono"
        />
        <SelectFieldInput
          label="Route to"
          options={targetOptions}
          value={target}
          onValueChange={setTarget}
          containerClassName="w-full"
        />

        <div className="flex flex-wrap items-center gap-2 sm:col-span-2 lg:col-span-1">
          <Button
            type="submit"
            variant="primary"
            size="sm"
            disabled={disabled || writeBusy}
          >
            <Database size={13} />
            {pendingOp === "put" ? "Writing…" : "PUT"}
          </Button>
          <Button
            variant="dangerGhost"
            size="sm"
            disabled={disabled || writeBusy}
            onClick={() => submit("delete")}
          >
            <Trash2 size={13} />
            {pendingOp === "delete" ? "Deleting…" : "DELETE"}
          </Button>
          <Button
            variant="secondary"
            size="sm"
            disabled={disabled || getBusy}
            onClick={() => submit("get")}
          >
            {pendingOp === "get" ? "Reading…" : "GET"}
          </Button>
        </div>
      </form>

      <p className="mt-3 text-[12px] leading-5 text-faint">
        Try routing a PUT to a follower: it rejects the write with{" "}
        <code className="rounded bg-sidebar px-1 py-0.5 font-mono text-[11px] text-ink-2">
          node is not the leader
        </code>
        . Auto mode waits for the current leader and retries while an election
        settles.
      </p>

      {result ? (
        <div
          className={cn(
            "mt-4 rounded-lg border px-3.5 py-3",
            result.ok
              ? "border-green/25 bg-green-soft/50"
              : "border-red/25 bg-red-soft/50",
          )}
        >
          <div className="flex flex-wrap items-center gap-2 text-[12.5px]">
            {result.ok ? (
              <CheckCircle2 size={15} className="shrink-0 text-green" />
            ) : (
              <XCircle size={15} className="shrink-0 text-red" />
            )}
            <Badge tone={result.ok ? "green" : "red"}>
              {result.op.toUpperCase()}
            </Badge>
            <span className="min-w-0 flex-1 font-medium text-ink">
              {result.message}
            </span>
            {result.targetNodeId !== undefined ? (
              <span className="font-mono text-[10.5px] text-faint">
                via N{result.targetNodeId}
              </span>
            ) : null}
            {result.status !== undefined ? (
              <span className="font-mono text-[10.5px] text-faint">
                HTTP {result.status}
              </span>
            ) : null}
          </div>

          {result.results && result.results.length > 0 ? (
            <div className="mt-2.5 flex flex-wrap gap-1.5">
              {result.results.map((item) => (
                <div
                  key={item.nodeId}
                  className={cn(
                    "inline-flex items-center gap-1.5 rounded border bg-paper px-2 py-1 text-[11px]",
                    item.status === 200
                      ? "border-green/30"
                      : "border-red/30",
                  )}
                >
                  <span
                    className={cn(
                      "size-1.5 rounded-full",
                      item.status === 200 ? "bg-green" : "bg-red",
                    )}
                    aria-hidden
                  />
                  <span className="font-mono text-[10px] text-faint">
                    N{item.nodeId}
                  </span>
                  <span
                    className={cn(
                      "max-w-44 truncate font-mono text-[10.5px]",
                      item.status === 200 ? "text-ink-2" : "text-red-ink",
                    )}
                  >
                    {item.status === 200
                      ? truncate(item.value ?? "", 26)
                      : (item.error ?? "not found")}
                  </span>
                </div>
              ))}
            </div>
          ) : null}

          {!result.ok && result.status === 503 ? (
            <p className="mt-2 text-[11.5px] leading-5 text-red-ink">
              Only the leader accepts writes. This rejection is Raft doing its
              job — the client must retry against the leader.
            </p>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}
