"use client";

import { forwardRef, useId, type ComponentPropsWithoutRef } from "react";

import { cn } from "@/lib/cn";

export type TextFieldInputProps = Readonly<
  {
    label?: string;
    hint?: string;
    error?: boolean;
    errorMessage?: string;
    containerClassName?: string;
  } & Omit<ComponentPropsWithoutRef<"input">, "size">
>;

// Adapted from Opensource UI's TextFieldInput: hairline border, quiet focus,
// label + hint + error wired for screen readers.
export const TextFieldInput = forwardRef<HTMLInputElement, TextFieldInputProps>(
  function TextFieldInput(
    {
      className,
      containerClassName,
      id,
      label = "Label",
      hint,
      error = false,
      errorMessage = "This field is required.",
      disabled,
      required,
      type = "text",
      ...props
    },
    ref,
  ) {
    const generatedId = useId();
    const inputId = id ?? generatedId;
    const hintId = `${inputId}-hint`;
    const errorId = `${inputId}-error`;

    return (
      <div
        data-slot="text-field-input"
        data-error={error || undefined}
        className={cn("w-full font-sans", containerClassName)}
      >
        <label
          htmlFor={inputId}
          className="mb-1 block text-[12px] font-medium text-muted"
        >
          {label}
          {required ? (
            <span className="ml-0.5 text-red" aria-hidden>
              *
            </span>
          ) : null}
        </label>

        <input
          ref={ref}
          id={inputId}
          type={type}
          disabled={disabled}
          required={required}
          aria-invalid={error || undefined}
          aria-describedby={error ? errorId : hint ? hintId : undefined}
          className={cn(
            "h-8 w-full rounded-md border bg-paper px-2.5 font-sans text-[13px] text-ink transition-[border-color,background-color] duration-150 outline-none placeholder:text-faint focus:border-blue disabled:cursor-not-allowed disabled:bg-sidebar disabled:text-faint",
            error ? "border-red/60 focus:border-red" : "border-line-2",
            className,
          )}
          {...props}
        />

        {error ? (
          <p id={errorId} role="alert" className="mt-1 text-[11px] text-red">
            {errorMessage}
          </p>
        ) : hint ? (
          <p id={hintId} className="mt-1 text-[11px] text-faint">
            {hint}
          </p>
        ) : null}
      </div>
    );
  },
);

TextFieldInput.displayName = "TextFieldInput";
