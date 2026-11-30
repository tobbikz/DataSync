"use client";

import { usePolling } from "@/lib/use-polling";
import type { HealthStatus } from "@/lib/health";

export function SystemHealth() {
  const { data: health } = usePolling<HealthStatus>(
    () => fetch("/api/health").then((r) => r.json()),
    30_000,
  );

  const infraOk = health
    ? health.datasync.ok && health.datalake.ok && health.kafka.ok && health.cli.ok
    : false;

  const pipelineOk = health?.pipelineOk ?? true;
  const allOk = health ? infraOk && pipelineOk : false;

  const tone = !health
    ? "status-dot--idle"
    : allOk
      ? "status-dot--ok"
      : "status-dot--warn";

  return (
    <div className="panel inline-flex flex-wrap items-center gap-x-2.5 gap-y-1 px-4 py-2.5">
      <span className={`status-dot ${tone}`} aria-hidden />
      <span className="text-[11px] font-semibold uppercase tracking-wide text-foreground-secondary">
        System status
      </span>
      <span
        className={`text-[11px] font-semibold uppercase tracking-wide ${
          !health
            ? "text-foreground-muted"
            : allOk
              ? "text-success"
              : "text-warning"
        }`}
      >
        {!health ? "…" : allOk ? "operational" : "degraded"}
      </span>
    </div>
  );
}
