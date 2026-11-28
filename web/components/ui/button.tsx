"use client";

import { forwardRef, type ComponentPropsWithoutRef } from "react";

import { cn } from "@/lib/cn";

export type ButtonVariant =
  | "primary"
  | "secondary"
  | "ghost"
  | "danger"
  | "dangerGhost";

export type ButtonSize = "sm" | "md" | "icon" | "iconSm";

export type ButtonProps = Readonly<
  {
    variant?: ButtonVariant;
    size?: ButtonSize;
  } & ComponentPropsWithoutRef<"button">
>;

const BASE =
  "inline-flex shrink-0 cursor-pointer items-center justify-center gap-1.5 rounded-md font-medium outline-none select-none transition-[background-color,border-color,color,box-shadow,opacity] duration-150 focus-visible:ring-2 focus-visible:ring-blue/25 disabled:pointer-events-none disabled:opacity-40";

const VARIANT: Record<ButtonVariant, string> = {
  primary:
    "border border-transparent bg-blue text-white shadow-[0_1px_2px_rgba(15,15,15,0.12)] hover:bg-blue-dark",
  secondary:
    "border border-line-2 bg-paper text-ink hover:border-line-2 hover:bg-sidebar",
  ghost: "border border-transparent text-muted hover:bg-hover hover:text-ink",
  danger:
    "border border-transparent bg-red text-white shadow-[0_1px_2px_rgba(0,0,0,0.3)] hover:bg-[#c9524c]",
  dangerGhost:
    "border border-transparent text-red-ink hover:bg-red-soft hover:text-red-ink",
};

const SIZE: Record<ButtonSize, string> = {
  sm: "h-7 px-2.5 text-[13px]",
  md: "h-8 px-3 text-[13px]",
  icon: "size-8",
  iconSm: "size-7",
};

// Minimal Notion-style action button. Adapted from the Opensource UI button
// language: hairline borders, quiet fills, no glow.
export const Button = forwardRef<HTMLButtonElement, ButtonProps>(
  function Button(
    { className, variant = "secondary", size = "md", type = "button", ...props },
    ref,
  ) {
    return (
      <button
        ref={ref}
        type={type}
        className={cn(BASE, VARIANT[variant], SIZE[size], className)}
        {...props}
      />
    );
  },
);

Button.displayName = "Button";
