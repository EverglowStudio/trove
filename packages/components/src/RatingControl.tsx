import { useCallback, useRef } from "react";
import type { KeyboardEvent } from "react";

export type StarRating = 1 | 2 | 3 | 4 | 5;

export type RatingDisplayKind = "unrated" | "historical_zero" | "stars" | "historical_exact";

export interface RatingDisplayState {
  readonly kind: RatingDisplayKind;
  readonly filledStars: number;
  readonly rawRating100: number | null;
  readonly label: string;
}

/**
 * Pure display projection for `trove:rating100` honoring A06 semantics:
 * - `null`/`undefined`: missing attribute ("Unrated")
 * - `0`: present historical zero ("Rated 0" — distinct from Unrated!)
 * - `20/40/60/80/100`: 1..=5 full stars
 * - other `1..=100` (e.g. `79`): displays floor stars (never rounding 79 up to 4 stars)
 *   plus the exact raw score.
 */
export function describeRating100(rating100: number | null | undefined): RatingDisplayState {
  if (rating100 === null || rating100 === undefined) {
    return {
      kind: "unrated",
      filledStars: 0,
      rawRating100: null,
      label: "Unrated",
    };
  }
  if (rating100 === 0) {
    return {
      kind: "historical_zero",
      filledStars: 0,
      rawRating100: 0,
      label: "Rated 0 (historical)",
    };
  }
  const clamped = Math.max(0, Math.min(100, Math.trunc(rating100)));
  if (clamped > 0 && clamped % 20 === 0) {
    const stars = clamped / 20;
    return {
      kind: "stars",
      filledStars: stars,
      rawRating100: clamped,
      label: `${stars} ${stars === 1 ? "star" : "stars"}`,
    };
  }
  const floorStars = Math.floor(clamped / 20);
  return {
    kind: "historical_exact",
    filledStars: floorStars,
    rawRating100: clamped,
    label: `${clamped}/100 (historical)`,
  };
}

export interface RatingControlProps {
  readonly rating100: number | null | undefined;
  readonly onRate: (stars: StarRating) => void;
  readonly onClear: () => void;
  readonly locked?: boolean;
  readonly disabled?: boolean;
  readonly disabledReason?: string | null;
  readonly pending?: boolean;
  readonly ariaLabel?: string;
  readonly enableKeyboardShortcuts?: boolean;
  readonly showClearButton?: boolean;
  readonly className?: string;
}

const STARS: readonly StarRating[] = [1, 2, 3, 4, 5];

export function RatingControl({
  rating100,
  onRate,
  onClear,
  locked = false,
  disabled = false,
  disabledReason,
  pending = false,
  ariaLabel = "Work rating",
  enableKeyboardShortcuts = true,
  showClearButton = true,
  className,
}: RatingControlProps) {
  const display = describeRating100(rating100);
  const buttonRefs = useRef<Array<HTMLButtonElement | null>>([]);
  const isDisabled = locked || disabled || pending;
  const effectiveReason = locked
    ? (disabledReason?.trim() || "Rating field is locked")
    : disabled
      ? (disabledReason?.trim() || "Rating unavailable in current context")
      : pending
        ? "Rating update in progress"
        : undefined;

  const focusControlAt = useCallback((index: number) => {
    const total = showClearButton ? 6 : 5;
    const bounded = ((index % total) + total) % total;
    buttonRefs.current[bounded]?.focus();
  }, [showClearButton]);

  const handleKeyDown = useCallback(
    (event: KeyboardEvent<HTMLDivElement>) => {
      if (!enableKeyboardShortcuts) return;
      if (event.metaKey || event.ctrlKey || event.altKey) return;

      if (event.key >= "1" && event.key <= "5") {
        event.preventDefault();
        if (!isDisabled) {
          onRate(Number(event.key) as StarRating);
        }
        return;
      }
      if (event.key === "0" || event.key === "Backspace" || event.key === "Delete") {
        event.preventDefault();
        if (!isDisabled) {
          onClear();
        }
        return;
      }

      const activeIndex = buttonRefs.current.findIndex(
        (btn) => btn !== null && btn === event.target,
      );
      if (event.key === "ArrowRight" || event.key === "ArrowDown") {
        event.preventDefault();
        focusControlAt(activeIndex < 0 ? 0 : activeIndex + 1);
      } else if (event.key === "ArrowLeft" || event.key === "ArrowUp") {
        event.preventDefault();
        focusControlAt(activeIndex < 0 ? 4 : activeIndex - 1);
      } else if (event.key === "Home") {
        event.preventDefault();
        focusControlAt(0);
      } else if (event.key === "End") {
        event.preventDefault();
        focusControlAt(showClearButton ? 5 : 4);
      }
    },
    [enableKeyboardShortcuts, focusControlAt, isDisabled, onClear, onRate, showClearButton],
  );

  return (
    <div
      role="group"
      aria-label={ariaLabel}
      aria-disabled={isDisabled || undefined}
      className={className ? `trove-rating ${className}` : "trove-rating"}
      data-rating-state={display.kind}
      data-rating100={display.rawRating100 === null ? "" : String(display.rawRating100)}
      data-locked={locked ? "true" : "false"}
      data-disabled-reason={effectiveReason}
      title={effectiveReason}
      onKeyDown={handleKeyDown}
    >
      <div className="trove-rating-stars">
        {STARS.map((star, idx) => {
          const filled = star <= display.filledStars;
          const exactStarSelected = display.kind === "stars" && display.filledStars === star;
          return (
            <button
              key={star}
              ref={(node) => {
                buttonRefs.current[idx] = node;
              }}
              type="button"
              className="trove-rating-star"
              aria-label={`Rate ${star} ${star === 1 ? "star" : "stars"}`}
              aria-pressed={exactStarSelected}
              data-star={star}
              data-filled={filled ? "true" : "false"}
              disabled={isDisabled}
              title={effectiveReason ?? `Rate ${star} ${star === 1 ? "star" : "stars"} (key ${star})`}
              onClick={() => {
                if (!isDisabled) onRate(star);
              }}
            >
              {filled ? "★" : "☆"}
            </button>
          );
        })}
      </div>

      {showClearButton && (
        <button
          ref={(node) => {
            buttonRefs.current[5] = node;
          }}
          type="button"
          className="trove-btn trove-rating-clear"
          aria-label="Clear rating (0)"
          aria-pressed={display.kind === "unrated"}
          data-rating-clear="true"
          disabled={isDisabled}
          title={effectiveReason ?? "Clear rating (key 0)"}
          onClick={() => {
            if (!isDisabled) onClear();
          }}
        >
          Clear
        </button>
      )}

      <span className="trove-rating-meta" data-testid="rating-label">
        {display.label}
      </span>

      {locked && (
        <span className="trove-badge" data-tone="warning" data-testid="rating-locked-badge">
          Locked
        </span>
      )}

      {pending && (
        <span className="trove-badge" data-tone="accent" data-testid="rating-pending-badge">
          Saving…
        </span>
      )}

      {!locked && disabled && effectiveReason && (
        <span className="trove-disabled-reason" data-testid="rating-disabled-reason">
          {effectiveReason}
        </span>
      )}
    </div>
  );
}
