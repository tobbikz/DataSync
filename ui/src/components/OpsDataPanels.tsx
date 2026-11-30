"use client";

import Link from "next/link";
import { StatCard } from "./StatCard";
import { HealthLabel } from "./HealthDot";

export type CaptureLagRow = {
  conn_id: string;
  capture_status: string;
  capture_lag_seconds: number;
  is_unhealthy?: number;
  binlog_file?: string | null;
  binlog_position?: number | null;
  gtid_set?: string | null;
  kafka_connect_name?: string | null;
  server_uuid?: string | null;
  last_event_ts?: string | null;
  last_error?: string | null;
  updated_at?: string | null;
  last_failed_source_schema?: string | null;
  last_failed_source_table?: string | null;
};

export type FullLoadRow = {
  catalog_id: number;
  conn_id: string;
  source_schema: string;
  source_table: string;
  worker_id: number;
  batch_id: string;
  phase: string;
  rows_loaded: number | string;
  source_rows: number | string | null;
  last_pk?: string | null;
  slice_begin?: string | null;
  slice_end?: string | null;
  updated_at: string;
  pct_complete: number | string | null;
};

export type DlqRow = {
  dlq_id: number;
  logged_at: string;
  conn_id: string;
  source_schema: string;
  source_table: string;
  op: string;
  reason: string;
  error_sqlstate: string | null;
  error_message: string;
  status: string;
  retry_count?: number | string | null;
  kafka_topic?: string | null;
  kafka_partition?: number | null;
  kafka_offset?: number | string | null;
  gtid?: string | null;
  batch_id?: string | null;
  first_seen_at?: string | null;
};

export type SliceQuality = {
  slices24h: number;
  staleSlices: number;
  inactiveSlices: number;
  lagScanIncomplete: number;
  eventsSeen: number;
  eventsApplied: number;
  reconcileAbs: number;
  epmAvg: number;
  sliceKinds: number;
};

export type EngineCheckpointRow = {
  engine: string;
  conn_id: string;
  object_name: string;
  updated_at: string;
};

export type TopicPositionRow = {
  conn_id: string;
  source_schema: string;
  source_table: string;
  kafka_topic: string;
  kafka_partition: number;
  kafka_offset: number;
  apply_lag_seconds: number;
  status: string;
  last_applied_at: string | null;
  last_error: string | null;
  seconds_since_apply: number | null;
};

export type TableHealthRow = {
  conn_id: string;
  source_schema: string;
  source_table: string;
  status: string;
  rag: "GREEN" | "AMBER" | "RED";
  kafka_consumer_lag?: string | number;
  events_5m?: string | number;
  events_24h?: string | number;
  kafka_topic?: string | null;
  kafka_partition?: number | null;
};

function fmtTs(ts: string) {
  return new Date(ts).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function fmtTimeWithSeconds(ts: string) {
  return new Date(ts).toLocaleTimeString(undefined, {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function fmtDay(ts: string) {
  return new Date(ts).toLocaleDateString(undefined, {
    month: "short",
    day: "numeric",
  });
}

function SectionIntro({
  title,
  subtitle,
  action,
}: {
  title: string;
  subtitle?: string;
  action?: React.ReactNode;
}) {
  return (
    <div className="flex flex-wrap items-end justify-between gap-3 px-0.5">
      <div>
        <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
          {title}
        </p>
        {subtitle ? (
          <p className="mt-1 text-[12px] text-foreground-secondary">{subtitle}</p>
        ) : null}
      </div>
      {action}
    </div>
  );
}

function EmptyCard({ label }: { label: string }) {
  return (
    <div className={`${cardClass} px-6 py-10 text-center`}>
      <p className="text-[13px] font-medium text-foreground-secondary">{label}</p>
      <p className="mt-1 text-[12px] text-foreground-muted">Nothing to show right now</p>
    </div>
  );
}

const cardClass =
  "panel px-4 py-4 sm:px-5 transition-[box-shadow,border-color] duration-150 hover:border-accent/25 hover:shadow-md";

function MetricChip({ label, value }: { label: string; value: string }) {
  return (
    <span className="inline-flex items-baseline gap-1 rounded-lg bg-surface-muted/80 px-2 py-1">
      <span className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
        {label}
      </span>
      <span className="font-mono text-[12px] font-medium tabular-nums text-foreground">{value}</span>
    </span>
  );
}

export function SliceQualityStrip({ quality }: { quality: SliceQuality | undefined }) {
  if (!quality) return null;
  const unseen = Math.max(0, quality.eventsSeen - quality.eventsApplied);
  return (
    <div className="space-y-2.5">
      <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
        Slice quality — last 24h
      </p>
      <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-5">
        <StatCard compact label="Slices" value={String(quality.slices24h)} deltaTone="neutral" />
        <StatCard
          compact
          label="Stale"
          value={String(quality.staleSlices)}
          deltaTone={quality.staleSlices > 0 ? "warning" : "success"}
        />
        <StatCard
          compact
          label="Inactive"
          value={String(quality.inactiveSlices)}
          deltaTone={quality.inactiveSlices > 0 ? "warning" : "success"}
        />
        <StatCard
          compact
          label="Lag scan incomplete"
          value={String(quality.lagScanIncomplete)}
          deltaTone={quality.lagScanIncomplete > 0 ? "warning" : "success"}
        />
        <StatCard
          compact
          label="Seen − applied"
          value={String(unseen)}
          deltaTone={unseen > 0 ? "warning" : "success"}
        />
        <StatCard compact label="Avg events/min" value={String(quality.epmAvg)} deltaTone="neutral" />
        <StatCard
          compact
          label="Reconcile |Δ|"
          value={String(quality.reconcileAbs)}
          deltaTone={quality.reconcileAbs > 0 ? "warning" : "success"}
        />
        <StatCard compact label="Slice kinds" value={String(quality.sliceKinds)} deltaTone="neutral" />
        <StatCard compact label="Events seen" value={String(quality.eventsSeen)} deltaTone="neutral" />
        <StatCard compact label="Events applied" value={String(quality.eventsApplied)} deltaTone="neutral" />
      </div>
    </div>
  );
}

export function CaptureDetailPanel({ rows }: { rows: CaptureLagRow[] }) {
  return (
    <div className="space-y-3">
      <SectionIntro
        title="Capture positions"
        subtitle="Binlog / GTID, connect name, last event, failures"
      />
      {rows.length === 0 ? (
        <EmptyCard label="no capture positions" />
      ) : (
        <div className="grid gap-3">
          {rows.map((row) => {
            const healthy = row.capture_status === "healthy";
            const failed =
              row.last_failed_source_schema && row.last_failed_source_table
                ? `${row.last_failed_source_schema}.${row.last_failed_source_table}`
                : null;
            return (
              <div
                key={row.conn_id}
                className={`${cardClass} ${!healthy ? "border-warning/30 bg-warning-subtle/30" : ""}`}
              >
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div className="flex min-w-0 items-start gap-3.5">
                    <div className="mt-0.5 flex size-11 shrink-0 items-center justify-center rounded-xl bg-accent-subtle">
                      <span
                        className={`status-dot ${healthy ? "status-dot--ok" : "status-dot--warn"}`}
                        aria-hidden
                      />
                    </div>
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="text-[14px] font-semibold tracking-tight text-foreground">
                          {row.conn_id}
                        </p>
                        <span
                          className={`inline-flex items-center gap-1.5 text-[11px] font-medium ${
                            healthy ? "text-success" : "text-warning"
                          }`}
                        >
                          {row.capture_status}
                        </span>
                      </div>
                      <p className="mt-1 text-[12px] text-foreground-secondary">
                        Lag {row.capture_lag_seconds}s
                        {row.kafka_connect_name ? (
                          <>
                            <span className="text-foreground-muted"> · </span>
                            {row.kafka_connect_name}
                          </>
                        ) : null}
                        {row.last_event_ts ? (
                          <>
                            <span className="text-foreground-muted"> · </span>
                            last {fmtTs(row.last_event_ts)}
                          </>
                        ) : null}
                      </p>
                      {row.binlog_file ? (
                        <p className="mt-1.5 font-mono text-[11px] text-foreground-muted">
                          {row.binlog_file}
                          {row.binlog_position != null ? ` @ ${row.binlog_position}` : ""}
                        </p>
                      ) : null}
                      {row.gtid_set ? (
                        <p className="mt-0.5 max-w-xl truncate font-mono text-[10px] text-foreground-muted" title={row.gtid_set}>
                          gtid {row.gtid_set}
                        </p>
                      ) : null}
                      {row.last_error || failed ? (
                        <p className="mt-1.5 text-[12px] text-warning">
                          {row.last_error ?? failed}
                        </p>
                      ) : null}
                    </div>
                  </div>
                  {row.server_uuid ? (
                    <p className="max-w-[10rem] truncate font-mono text-[10px] text-foreground-muted" title={row.server_uuid}>
                      {row.server_uuid}
                    </p>
                  ) : null}
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

export function TopicPositionsPanel({ rows }: { rows: TopicPositionRow[] }) {
  return (
    <div className="space-y-3">
      <SectionIntro
        title="Topic positions"
        subtitle="Offset, partition, apply lag from apply_position"
      />
      {rows.length === 0 ? (
        <EmptyCard label="no apply positions" />
      ) : (
        <div className="grid gap-3">
          {rows.map((row) => {
            const lagWarn = Number(row.apply_lag_seconds ?? 0) > 0;
            const stale =
              String(row.status ?? "").toLowerCase() === "stale" ||
              String(row.status ?? "").toLowerCase() === "lagging" ||
              lagWarn;
            return (
              <div
                key={`${row.conn_id}.${row.source_schema}.${row.source_table}`}
                className={`${cardClass} ${stale || lagWarn ? "border-warning/25 bg-warning-subtle/20" : ""}`}
              >
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div className="flex min-w-0 items-start gap-3.5">
                    <div className="flex size-11 shrink-0 items-center justify-center rounded-xl bg-accent-subtle text-[12px] font-bold text-accent">
                      {(row.source_table?.[0] ?? "?").toUpperCase()}
                    </div>
                    <div className="min-w-0">
                      <p className="text-[14px] font-semibold tracking-tight text-foreground">
                        {row.source_schema}.{row.source_table}
                      </p>
                      <p className="mt-1 text-[12px] text-foreground-secondary">
                        <span className="font-mono text-[11px]">{row.conn_id}</span>
                        <span className="text-foreground-muted"> · </span>
                        {row.status}
                        <span className="text-foreground-muted"> · </span>
                        apply lag {row.apply_lag_seconds}s
                      </p>
                      <p className="mt-1.5 max-w-xl truncate font-mono text-[11px] text-foreground-muted" title={row.kafka_topic}>
                        {row.kafka_topic || "—"}
                        {row.kafka_partition != null ? ` · p${row.kafka_partition}` : ""}
                        {row.kafka_offset != null ? ` · off ${row.kafka_offset}` : ""}
                      </p>
                      {row.last_error ? (
                        <p className="mt-1.5 truncate text-[12px] text-error" title={row.last_error}>
                          {row.last_error}
                        </p>
                      ) : null}
                    </div>
                  </div>
                  <div className="text-right">
                    <p className="font-mono text-[12px] text-foreground-secondary">
                      {row.last_applied_at ? fmtTs(row.last_applied_at) : "—"}
                    </p>
                    <p className="mt-0.5 text-[11px] text-foreground-muted">last apply</p>
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

export function TableHealthPanel({
  rows,
  title = "Table health",
  subtitle = "Green = caught up · Warning = lag or load pending",
  catalogLink = false,
  rich = false,
}: {
  rows: TableHealthRow[];
  title?: string;
  subtitle?: string;
  catalogLink?: boolean;
  rich?: boolean;
}) {
  return (
    <div className="space-y-3">
      <SectionIntro
        title={title}
        subtitle={subtitle}
        action={
          catalogLink ? (
            <Link href="/dashboard/catalog" className="text-[11px] font-medium text-accent hover:underline">
              Open catalog →
            </Link>
          ) : null
        }
      />
      {rows.length === 0 ? (
        <EmptyCard label="no replicated tables" />
      ) : (
        <div className="grid gap-3">
          {rows.map((row) => (
            <div
              key={`${row.conn_id}.${row.source_schema}.${row.source_table}`}
              className={`${cardClass} ${
                row.rag === "RED"
                  ? "border-error/30 bg-error-subtle/30"
                  : row.rag === "AMBER"
                    ? "border-warning/25 bg-warning-subtle/20"
                    : ""
              }`}
            >
              <div className="flex flex-wrap items-center justify-between gap-4">
                <div className="flex min-w-0 items-center gap-3.5">
                  <div className="flex size-11 shrink-0 items-center justify-center rounded-xl bg-accent-subtle text-[12px] font-bold text-accent">
                    {(row.source_table?.[0] ?? "?").toUpperCase()}
                  </div>
                  <div className="min-w-0">
                    <div className="flex flex-wrap items-center gap-2">
                      <p className="truncate text-[14px] font-semibold tracking-tight text-foreground">
                        {row.source_schema}.{row.source_table}
                      </p>
                      <HealthLabel rag={row.rag} />
                    </div>
                    <p className="mt-1 truncate text-[12px] text-foreground-secondary">
                      <span className="font-mono text-[11px]">{row.conn_id}</span>
                      <span className="text-foreground-muted"> · </span>
                      {row.status}
                      <span className="text-foreground-muted"> · </span>
                      lag {Number(row.kafka_consumer_lag ?? 0)}
                      {rich ? (
                        <>
                          <span className="text-foreground-muted"> · </span>
                          {Number(row.events_5m ?? 0)} msgs 5m
                          <span className="text-foreground-muted"> · </span>
                          {Number(row.events_24h ?? 0)} msgs 24h
                        </>
                      ) : null}
                    </p>
                    {rich && row.kafka_topic ? (
                      <p className="mt-1 max-w-xl truncate font-mono text-[11px] text-foreground-muted">
                        {row.kafka_topic}
                        {row.kafka_partition != null ? ` p${row.kafka_partition}` : ""}
                      </p>
                    ) : null}
                  </div>
                </div>
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

export function FullLoadPanel({ rows }: { rows: FullLoadRow[] }) {
  return (
    <div className="space-y-3">
      <SectionIntro title="Full-load checkpoints" subtitle="Worker progress, phase, PK cursor" />
      {rows.length === 0 ? (
        <EmptyCard label="No active full-load checkpoints" />
      ) : (
        <div className="grid gap-3">
          {rows.map((row) => {
            const pct = row.pct_complete != null ? Number(row.pct_complete) : null;
            return (
              <div key={`${row.catalog_id}-${row.worker_id}`} className={cardClass}>
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div className="flex min-w-0 flex-1 items-start gap-3.5">
                    <div className="flex size-11 shrink-0 items-center justify-center rounded-xl bg-accent-subtle text-[12px] font-bold text-accent">
                      {(row.source_table?.[0] ?? "?").toUpperCase()}
                    </div>
                    <div className="min-w-0 flex-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="truncate text-[14px] font-semibold tracking-tight text-foreground">
                          {row.source_schema}.{row.source_table}
                        </p>
                        <span className="rounded-md bg-surface-muted px-1.5 py-0.5 text-[10px] font-medium uppercase tracking-wide text-foreground-muted">
                          {row.phase}
                        </span>
                      </div>
                      <p className="mt-1.5 font-mono text-[12px] text-foreground-secondary">
                        <span className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
                          Conn{" "}
                        </span>
                        {row.conn_id}
                      </p>
                      <div className="mt-3 flex flex-wrap items-center gap-1.5">
                        <MetricChip label="Worker" value={String(row.worker_id)} />
                        <MetricChip
                          label="Rows"
                          value={
                            row.source_rows != null
                              ? `${row.rows_loaded} / ${row.source_rows}`
                              : String(row.rows_loaded)
                          }
                        />
                        {pct != null ? <MetricChip label="Done" value={`${pct}%`} /> : null}
                      </div>
                      {pct != null ? (
                        <div className="mt-2.5 max-w-sm">
                          <div className="h-1.5 overflow-hidden rounded-full bg-surface-muted">
                            <div
                              className="h-full rounded-full bg-accent"
                              style={{ width: `${Math.min(100, Math.max(0, pct))}%` }}
                            />
                          </div>
                        </div>
                      ) : null}
                      {row.last_pk ? (
                        <p className="mt-1.5 max-w-xl truncate font-mono text-[11px] text-foreground-muted" title={row.last_pk}>
                          pk {row.last_pk}
                        </p>
                      ) : null}
                    </div>
                  </div>
                  <div className="shrink-0 text-right">
                    <time className="font-mono text-[12px] tabular-nums text-foreground-secondary">
                      {fmtTimeWithSeconds(row.updated_at)}
                    </time>
                    <p className="mt-0.5 text-[11px] text-foreground-muted">{fmtDay(row.updated_at)}</p>
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

export function DlqPanel({ rows }: { rows: DlqRow[] }) {
  return (
    <div className="space-y-3">
      <SectionIntro
        title="Apply DLQ (parked)"
        subtitle="Retries, Kafka offset, reason — bad rows parked without quarantining the table"
      />
      {rows.length === 0 ? (
        <EmptyCard label="No parked DLQ rows" />
      ) : (
        <div className="grid gap-3">
          {rows.map((row) => (
            <div key={row.dlq_id} className={`${cardClass} border-error/25 bg-error-subtle/20`}>
              <div className="flex flex-wrap items-start justify-between gap-4">
                <div className="flex min-w-0 flex-1 items-start gap-3.5">
                  <div className="flex size-11 shrink-0 items-center justify-center rounded-xl bg-error-subtle text-[12px] font-bold text-error">
                    {(row.source_table?.[0] ?? "?").toUpperCase()}
                  </div>
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <p className="truncate text-[14px] font-semibold tracking-tight text-foreground">
                        {row.source_schema}.{row.source_table}
                      </p>
                      <span className="rounded-md bg-error-subtle px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wide text-error">
                        {row.op}
                      </span>
                    </div>
                    <p className="mt-1.5 font-mono text-[12px] text-foreground-secondary">
                      <span className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
                        Conn{" "}
                      </span>
                      {row.conn_id}
                    </p>
                    <p className="mt-2 text-[13px] leading-snug text-foreground">
                      {row.error_sqlstate ? `[${row.error_sqlstate}] ` : ""}
                      {row.error_message}
                    </p>
                    <div className="mt-2.5 flex flex-wrap items-center gap-1.5">
                      <MetricChip label="Reason" value={row.reason} />
                      <MetricChip label="Retries" value={String(row.retry_count ?? 0)} />
                    </div>
                    {row.kafka_topic ? (
                      <p className="mt-1.5 font-mono text-[11px] text-foreground-muted">
                        {row.kafka_topic}
                        {row.kafka_partition != null ? ` · p${row.kafka_partition}` : ""}
                        {row.kafka_offset != null ? ` · off ${row.kafka_offset}` : ""}
                      </p>
                    ) : null}
                  </div>
                </div>
                <div className="shrink-0 text-right">
                  <time className="font-mono text-[12px] tabular-nums text-foreground-secondary">
                    {fmtTimeWithSeconds(row.logged_at)}
                  </time>
                  <p className="mt-0.5 text-[11px] text-foreground-muted">{fmtDay(row.logged_at)}</p>
                </div>
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

export type GapEventRow = {
  gap_id: number;
  detected_at: string;
  conn_id: string;
  db_engine?: string;
  gap_side?: string;
  gap_kind: string;
  source_schema?: string | null;
  source_table?: string | null;
  detail?: string | null;
  remediation: string;
  tables_flagged?: number;
  resolved_at?: string | null;
  batch_id?: string | null;
};

export function GapEventsPanel({ rows }: { rows: GapEventRow[] }) {
  return (
    <div className="space-y-3">
      <SectionIntro title="Gap events" subtitle="Detected gaps and remediation hints" />
      {rows.length === 0 ? (
        <EmptyCard label="No gap events" />
      ) : (
        <div className="grid gap-3">
          {rows.map((row) => {
            const table =
              row.source_schema && row.source_table
                ? `${row.source_schema}.${row.source_table}`
                : null;
            const open = !row.resolved_at;
            return (
              <div
                key={row.gap_id}
                className={`${cardClass} ${open ? "border-warning/25 bg-warning-subtle/20" : ""}`}
              >
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div className="flex min-w-0 flex-1 items-start gap-3.5">
                    <div
                      className={`flex size-11 shrink-0 items-center justify-center rounded-xl text-[12px] font-bold ${
                        open
                          ? "bg-warning-subtle text-warning"
                          : "bg-surface-muted text-foreground-muted"
                      }`}
                    >
                      G
                    </div>
                    <div className="min-w-0 flex-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="text-[14px] font-semibold tracking-tight text-foreground">
                          {row.gap_kind}
                        </p>
                        <span
                          className={`rounded-md px-1.5 py-0.5 text-[10px] font-semibold uppercase tracking-wide ${
                            open
                              ? "bg-warning-subtle text-warning"
                              : "bg-surface-muted text-foreground-muted"
                          }`}
                        >
                          {open ? "open" : "resolved"}
                        </span>
                        {table ? (
                          <span className="font-mono text-[11px] text-foreground-secondary">{table}</span>
                        ) : null}
                      </div>
                      <p className="mt-1.5 font-mono text-[12px] text-foreground-secondary">
                        <span className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
                          Conn{" "}
                        </span>
                        {row.conn_id}
                      </p>
                      <p className="mt-2 text-[13px] leading-snug text-foreground">
                        {row.remediation}
                      </p>
                      {row.detail ? (
                        <p className="mt-1.5 max-w-2xl truncate text-[12px] text-foreground-muted" title={row.detail}>
                          {row.detail}
                        </p>
                      ) : null}
                    </div>
                  </div>
                  <div className="shrink-0 text-right">
                    <time className="font-mono text-[12px] tabular-nums text-foreground-secondary">
                      {fmtTimeWithSeconds(row.detected_at)}
                    </time>
                    <p className="mt-0.5 text-[11px] text-foreground-muted">{fmtDay(row.detected_at)}</p>
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

export type ApplySliceTailRow = {
  logged_at: string;
  conn_id: string;
  source_schema: string;
  source_table: string;
  apply_health_rag: string;
  events_total: string | number;
  events_inserts?: string | number;
  events_updates?: string | number;
  events_deletes?: string | number;
  events_seen_in_slice?: string | number;
  duration_ms: string | number;
  kafka_consumer_lag: string | number;
  kafka_partition_lag?: string | number | null;
  is_stale?: boolean;
  is_inactive?: boolean;
  is_quarantined?: boolean;
  lag_scan_complete?: boolean;
  slice_kind?: string;
  reconcile_row_delta?: string | number | null;
  health_reason?: string;
};

function DmlPills({
  inserts,
  updates,
  deletes,
}: {
  inserts: number;
  updates: number;
  deletes: number;
}) {
  return (
    <div className="flex flex-wrap items-center gap-1">
      {inserts > 0 ? (
        <span className="inline-flex items-center gap-0.5 rounded border border-success/30 bg-success-subtle px-1.5 py-0.5 text-[10px] font-semibold text-success">
          +{inserts} I
        </span>
      ) : null}
      {updates > 0 ? (
        <span className="inline-flex items-center gap-0.5 rounded border border-accent/30 bg-accent-subtle px-1.5 py-0.5 text-[10px] font-semibold text-accent">
          ~{updates} U
        </span>
      ) : null}
      {deletes > 0 ? (
        <span className="inline-flex items-center gap-0.5 rounded border border-error/30 bg-error-subtle px-1.5 py-0.5 text-[10px] font-semibold text-error">
          −{deletes} D
        </span>
      ) : null}
      {inserts === 0 && updates === 0 && deletes === 0 ? (
        <span className="text-foreground-muted">—</span>
      ) : null}
    </div>
  );
}

export function ApplySliceTailPanel({ rows }: { rows: ApplySliceTailRow[] }) {
  return (
    <div className="space-y-3">
      <SectionIntro
        title="Apply slice tail"
        subtitle="Conn · table · seen/applied · lag · DML"
      />
      {rows.length === 0 ? (
        <EmptyCard label="no apply slices in last 24h" />
      ) : (
        <div className="grid gap-3">
          {rows.map((row, i) => {
            const ins = Number(row.events_inserts ?? 0);
            const upd = Number(row.events_updates ?? 0);
            const del = Number(row.events_deletes ?? 0);
            const rag = row.apply_health_rag as "GREEN" | "AMBER" | "RED";
            const seen = Number(row.events_seen_in_slice ?? 0);
            const applied = Number(row.events_total ?? 0);
            const lag = Number(row.kafka_consumer_lag ?? 0);
            const partLag =
              row.kafka_partition_lag != null ? Number(row.kafka_partition_lag) : null;
            const flags = [
              row.is_stale ? "stale" : null,
              row.is_inactive ? "inactive" : null,
              row.is_quarantined ? "quarantined" : null,
              row.lag_scan_complete === false ? "lag scan incomplete" : null,
            ].filter(Boolean);
            return (
              <div
                key={`${row.logged_at}-${row.conn_id}-${row.source_schema}-${row.source_table}-${i}`}
                className={`${cardClass} ${
                  rag === "RED"
                    ? "border-error/30 bg-error-subtle/30"
                    : rag === "AMBER"
                      ? "border-warning/25 bg-warning-subtle/20"
                      : ""
                }`}
              >
                <div className="flex flex-wrap items-start justify-between gap-4">
                  <div className="flex min-w-0 flex-1 items-start gap-3.5">
                    <div className="flex size-11 shrink-0 items-center justify-center rounded-xl bg-accent-subtle text-[12px] font-bold text-accent">
                      {(row.source_table?.[0] ?? "?").toUpperCase()}
                    </div>
                    <div className="min-w-0 flex-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="truncate text-[14px] font-semibold tracking-tight text-foreground">
                          {row.source_schema}.{row.source_table}
                        </p>
                        <HealthLabel rag={rag} />
                        {row.slice_kind ? (
                          <span className="rounded-md bg-surface-muted px-1.5 py-0.5 text-[10px] font-medium uppercase tracking-wide text-foreground-muted">
                            {row.slice_kind}
                          </span>
                        ) : null}
                      </div>

                      <p className="mt-1.5 font-mono text-[12px] text-foreground-secondary">
                        <span className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
                          Conn{" "}
                        </span>
                        {row.conn_id}
                      </p>

                      <div className="mt-3 flex flex-wrap items-center gap-1.5">
                        <MetricChip label="Seen" value={String(seen)} />
                        <MetricChip label="Applied" value={String(applied)} />
                        <MetricChip label="Duration" value={`${Number(row.duration_ms ?? 0)} ms`} />
                        <MetricChip
                          label="Lag"
                          value={partLag != null ? `${lag} · p${partLag}` : String(lag)}
                        />
                      </div>

                      <div className="mt-2.5 flex flex-wrap items-center gap-2">
                        <DmlPills inserts={ins} updates={upd} deletes={del} />
                        {flags.length > 0 ? (
                          <span className="text-[11px] text-foreground-muted">
                            {flags.join(" · ")}
                          </span>
                        ) : null}
                        {row.reconcile_row_delta != null && Number(row.reconcile_row_delta) !== 0 ? (
                          <span className="text-[11px] text-warning">
                            Δ {String(row.reconcile_row_delta)}
                          </span>
                        ) : null}
                      </div>

                      {row.health_reason && row.health_reason !== "healthy" ? (
                        <p
                          className="mt-1.5 max-w-xl truncate text-[12px] text-foreground-muted"
                          title={row.health_reason}
                        >
                          {row.health_reason}
                        </p>
                      ) : null}
                    </div>
                  </div>

                  <div className="shrink-0 text-right">
                    <time className="font-mono text-[12px] tabular-nums text-foreground-secondary">
                      {fmtTimeWithSeconds(row.logged_at)}
                    </time>
                    <p className="mt-0.5 text-[11px] text-foreground-muted">
                      {fmtDay(row.logged_at)}
                    </p>
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}

export function EngineCheckpointsPanel({ rows }: { rows: EngineCheckpointRow[] }) {
  if (rows.length === 0) return null;
  return (
    <div className="space-y-3">
      <SectionIntro
        title="Engine checkpoints"
        subtitle="Mongo resume tokens · MSSQL LSN cursors"
      />
      <div className="grid gap-3">
        {rows.map((row, i) => (
          <div
            key={`${row.engine}-${row.conn_id}-${row.object_name}-${i}`}
            className={cardClass}
          >
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div>
                <p className="text-[14px] font-semibold tracking-tight text-foreground">
                  {row.object_name}
                </p>
                <p className="mt-1 text-[12px] text-foreground-secondary">
                  {row.engine}
                  <span className="text-foreground-muted"> · </span>
                  <span className="font-mono text-[11px]">{row.conn_id}</span>
                </p>
              </div>
              <p className="font-mono text-[11px] text-foreground-muted">{fmtTs(row.updated_at)}</p>
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}
