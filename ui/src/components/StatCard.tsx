interface StatCardProps {
  label: string;
  value: string;
  delta?: string;
  deltaTone?: "success" | "warning" | "error" | "neutral";
  /** Dense monitor strip — less air. */
  compact?: boolean;
}

export function StatCard({
  label,
  value,
  delta,
  deltaTone = "neutral",
  compact = false,
}: StatCardProps) {
  const flag =
    deltaTone === "success"
      ? "status-dot--ok"
      : deltaTone === "warning"
        ? "status-dot--warn"
        : deltaTone === "error"
          ? "status-dot--error"
          : "status-dot--idle";

  return (
    <div className={`panel ${compact ? "px-4 py-3.5" : "p-5"}`}>
      <div className="flex items-center gap-2">
        <span className={`status-dot ${flag}`} aria-hidden />
        <p className="text-[10px] font-medium uppercase tracking-wide text-foreground-muted">
          {label}
        </p>
      </div>
      <div className={`${compact ? "mt-1.5" : "mt-2"} flex items-baseline justify-between gap-2`}>
        <p
          className={`font-mono font-semibold tabular-nums tracking-tight text-foreground ${
            compact ? "text-xl" : "text-2xl"
          }`}
        >
          {value}
        </p>
        {delta ? (
          <span className="text-[11px] font-medium text-foreground-muted">{delta}</span>
        ) : null}
      </div>
    </div>
  );
}
