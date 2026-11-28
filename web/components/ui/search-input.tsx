"use client";

import {
  forwardRef,
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
  type ChangeEvent,
  type ComponentPropsWithoutRef,
} from "react";

import { Search, X } from "lucide-react";

import { cn } from "@/lib/cn";

export type SearchInputProps = Readonly<
  {
    label?: string;
    hint?: string;
    error?: boolean;
    errorMessage?: string;
    clearLabel?: string;
    containerClassName?: string;
    onClear?: () => void;
  } & Omit<ComponentPropsWithoutRef<"input">, "size" | "type" | "onChange">
> & {
  onChange?: (value: string, event?: ChangeEvent<HTMLInputElement>) => void;
};

// Adapted from Opensource UI's SearchInput: leading search glyph, quiet clear
// affordance, controlled or uncontrolled.
export const SearchInput = forwardRef<HTMLInputElement, SearchInputProps>(
  function SearchInput(
    {
      className,
      containerClassName,
      id,
      label = "Search",
      hint,
      error = false,
      errorMessage = "Enter a valid search term.",
      clearLabel = "Clear search",
      disabled,
      value,
      defaultValue = "",
      placeholder = "Search…",
      onChange,
      onClear,
      ...props
    },
    ref,
  ) {
    const generatedId = useId();
    const inputId = id ?? generatedId;
    const hintId = `${inputId}-hint`;
    const errorId = `${inputId}-error`;
    const localRef = useRef<HTMLInputElement | null>(null);

    const isControlled = value !== undefined;
    const [internal, setInternal] = useState(String(defaultValue));
    const current = isControlled ? String(value) : internal;
    const hasValue = current.length > 0;

    const handleChange = useCallback(
      (event: ChangeEvent<HTMLInputElement>) => {
        const next = event.target.value;
        if (!isControlled) setInternal(next);
        onChange?.(next, event);
      },
      [isControlled, onChange],
    );

    const handleClear = useCallback(() => {
      if (!isControlled) setInternal("");
      onChange?.("");
      onClear?.();
      localRef.current?.focus();
    }, [isControlled, onClear, onChange]);

    const setRefs = useCallback(
      (node: HTMLInputElement | null) => {
        localRef.current = node;
        if (typeof ref === "function") ref(node);
        else if (ref) ref.current = node;
      },
      [ref],
    );

    useEffect(() => {
      if (isControlled) return;
      const form = localRef.current?.form;
      if (!form) return;
      const handleReset = () => setInternal(String(defaultValue));
      form.addEventListener("reset", handleReset);
      return () => form.removeEventListener("reset", handleReset);
    }, [defaultValue, isControlled]);

    return (
      <div
        data-slot="search-input"
        data-error={error || undefined}
        className={cn("w-full font-sans", containerClassName)}
      >
        <label htmlFor={inputId} className="sr-only">
          {label}
        </label>

        <div className="relative">
          <Search
            size={14}
            strokeWidth={2}
            aria-hidden
            className="pointer-events-none absolute top-1/2 left-2.5 -translate-y-1/2 text-faint"
          />

          <input
            ref={setRefs}
            id={inputId}
            type="search"
            role="searchbox"
            disabled={disabled}
            value={current}
            placeholder={placeholder}
            aria-invalid={error || undefined}
            aria-describedby={error ? errorId : hint ? hintId : undefined}
            onChange={handleChange}
            className={cn(
              "h-8 w-full rounded-md border bg-paper py-1.5 pr-8 pl-8 font-sans text-[13px] text-ink transition-[border-color,background-color] duration-150 outline-none placeholder:text-faint focus:border-blue disabled:cursor-not-allowed disabled:bg-sidebar disabled:text-faint",
              "[&::-webkit-search-cancel-button]:hidden [&::-webkit-search-decoration]:hidden",
              error ? "border-red/60 focus:border-red" : "border-line-2",
              className,
            )}
            {...props}
          />

          {hasValue && !disabled ? (
            <button
              type="button"
              aria-label={clearLabel}
              onClick={handleClear}
              className="absolute top-1/2 right-1.5 flex size-5 -translate-y-1/2 cursor-pointer items-center justify-center rounded text-faint transition-colors hover:bg-hover hover:text-ink-2"
            >
              <X size={12} strokeWidth={2} aria-hidden />
            </button>
          ) : null}
        </div>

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

SearchInput.displayName = "SearchInput";
