import type { ReactNode } from "react";

import { cn } from "@/lib/cn";

export function SectionHeading({
  id,
  icon,
  title,
  description,
  action,
  className,
}: {
  id?: string;
  icon?: ReactNode;
  title: string;
  description?: ReactNode;
  action?: ReactNode;
  className?: string;
}) {
  return (
    <div
      className={cn(
        "flex flex-wrap items-start justify-between gap-3",
        className,
      )}
    >
      <div className="flex min-w-0 items-start gap-2.5">
        {icon ? (
          <span className="mt-0.5 flex size-6 shrink-0 items-center justify-center rounded-md bg-sidebar text-muted">
            {icon}
          </span>
        ) : null}
        <div className="min-w-0">
          <h2
            id={id}
            className="text-[15px] leading-6 font-semibold tracking-[-0.01em] text-ink"
          >
            {title}
          </h2>
          {description ? (
            <p className="mt-0.5 max-w-[68ch] text-[13px] leading-5 text-muted">
              {description}
            </p>
          ) : null}
        </div>
      </div>
      {action ? <div className="shrink-0">{action}</div> : null}
    </div>
  );
}

export function EmptyState({
  title,
  description,
  className,
}: {
  title: string;
  description: string;
  className?: string;
}) {
  return (
    <div
      className={cn(
        "flex flex-col items-center justify-center gap-1 rounded-lg border border-dashed border-line-2 bg-sidebar/50 px-6 py-10 text-center",
        className,
      )}
    >
      <p className="text-[13px] font-medium text-ink-2">{title}</p>
      <p className="max-w-sm text-[12.5px] leading-5 text-muted">
        {description}
      </p>
    </div>
  );
}

export function Callout({
  icon,
  children,
  tone = "neutral",
  className,
}: {
  icon: ReactNode;
  children: ReactNode;
  tone?: "neutral" | "red" | "yellow";
  className?: string;
}) {
  const tones = {
    neutral: "bg-sidebar text-ink-2",
    red: "border border-red/25 bg-red-soft text-red-ink",
    yellow: "border border-yellow/25 bg-yellow-soft text-yellow-ink",
  } as const;

  return (
    <div
      className={cn(
        "flex gap-3 rounded-lg px-4 py-3 text-[13px] leading-6",
        tones[tone],
        className,
      )}
    >
      <span className="mt-0.5 shrink-0">{icon}</span>
      <div className="min-w-0">{children}</div>
    </div>
  );
}

export function Property({
  icon,
  label,
  children,
}: {
  icon?: ReactNode;
  label: string;
  children: ReactNode;
}) {
  return (
    <div className="flex items-center gap-1.5 text-[13px]">
      {icon ? <span className="text-faint">{icon}</span> : null}
      <span className="text-muted">{label}</span>
      <span className="font-medium text-ink">{children}</span>
    </div>
  );
}
