"use client";

import { AlertTriangle, Check, Info, X } from "lucide-react";

import { cn } from "@/lib/cn";

export type ToastKind = "ok" | "error" | "info";

const ICON: Record<ToastKind, typeof Check> = {
  ok: Check,
  error: AlertTriangle,
  info: Info,
};

const ICON_TONE: Record<ToastKind, string> = {
  ok: "bg-green-soft text-green-ink",
  error: "bg-red-soft text-red-ink",
  info: "bg-blue-soft text-blue-ink",
};

// Light snackbar adapted from Opensource UI's ToastNotificationBanner —
// white card, hairline border, colored status glyph.
export function Toast({
  kind = "info",
  message,
  onDismiss,
}: {
  kind?: ToastKind;
  message: string;
  onDismiss: () => void;
}) {
  const Icon = ICON[kind];

  return (
    <output
      role={kind === "error" ? "alert" : "status"}
      className={cn(
        "animate-toast-in fixed bottom-5 left-1/2 z-50 flex w-[min(440px,calc(100vw-2rem))] -translate-x-1/2 items-center gap-2.5 rounded-xl border border-line bg-sidebar/95 px-3 py-2.5 font-sans backdrop-blur-xl",
        "shadow-[0_8px_32px_-4px_rgba(0,0,0,0.55),0_0_0_1px_rgba(255,255,255,0.04)]",
      )}
    >
      <span
        aria-hidden
        className={cn(
          "flex size-5 shrink-0 items-center justify-center rounded-full",
          ICON_TONE[kind],
        )}
      >
        <Icon size={11} strokeWidth={3} />
      </span>

      <p className="min-w-0 flex-1 text-[13px] leading-tight text-ink-2">
        {message}
      </p>

      <button
        type="button"
        onClick={onDismiss}
        aria-label="Dismiss notification"
        className="flex size-5 shrink-0 cursor-pointer items-center justify-center rounded text-faint transition-colors hover:bg-hover hover:text-ink-2"
      >
        <X size={12} strokeWidth={2} />
      </button>
    </output>
  );
}
