"use client";

import { useState } from "react";
import {
  Bar,
  BarChart,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { StatCard } from "./StatCard";
import { usePolling } from "@/lib/use-polling";
import { PageMeta } from "./DashboardShell";
import { CHART, chartAxisTick, chartTooltip } from "@/lib/chart-theme";
import type { OpsView } from "@/lib/ops-nav";
import {
  ApplySliceTailPanel,
  CaptureDetailPanel,
  DlqPanel,
  EngineCheckpointsPanel,
  FullLoadPanel,
  GapEventsPanel,
  SliceQualityStrip,
  TableHealthPanel,
  TopicPositionsPanel,
  type CaptureLagRow,
  type DlqRow,
  type EngineCheckpointRow,
  type FullLoadRow,
  type SliceQuality,
} from "./OpsDataPanels";

interface OpsPayload {
  kpis: {
    connections: number;
    cdcReady: number;
    cdcInProgress: number;
    needsFullLoad: number;
    applyGreen: number;
    applyAmber: number;
    applyRed: number;
    errors24h: number;
    totalKafkaLag: number;
    droppedUnrecoverable24h: number;
    parseSkipped24h: number;
    dedupSkipped24h: number;
    eventLossTables: number;
    captureUnhealthy: number;
    maxCaptureLag: number;
    quarantinedTables: number;
    dlqParked: number;
    secondsSinceLastSlice: number;
  };
  eventsHourly: {
    event_ts: string;
    conn_id: string;
    events_total: string;
    events_inserts: string;
    events_updates: string;
    events_deletes: string;
  }[];
  captureLag: CaptureLagRow[];
  catalogStatus: { status: string; count: number }[];
  engineMix: { db_engine: string; count: number }[];
  errorsByComponent: { component: string; error_count: number }[];
  recentErrors: {
    log_id: number;
    logged_at: string;
    level: string;
    component: string;
    conn_id: string | null;
    message: string;
  }[];
  applyTail: {
    logged_at: string;
    conn_id: string;
    source_schema: string;
    source_table: string;
    batch_id?: string;
    apply_health_rag: string;
    events_total: string;
    events_inserts: string;
    events_updates: string;
    events_deletes: string;
    events_seen_in_slice?: string | number;
    events_per_minute?: string | number;
    duration_ms: string;
    kafka_consumer_lag: string;
    kafka_partition_lag?: string | number | null;
    capture_lag_seconds?: string | number;
    apply_lag_seconds?: string | number;
    seconds_since_last_apply?: string | number;
    is_stale?: boolean;
    is_inactive?: boolean;
    is_quarantined?: boolean;
    lag_scan_complete?: boolean;
    slice_kind?: string;
    reconcile_row_delta?: string | number | null;
    apply_position_status?: string | null;
    health_reason: string;
    event_loss_status?: string;
  }[];
  gapEvents: {
    gap_id: number;
    detected_at: string;
    conn_id: string;
    db_engine: string;
    gap_side: string;
    gap_kind: string;
    source_schema: string | null;
    source_table: string | null;
    detail: string | null;
    remediation: string;
    tables_flagged: number;
    resolved_at: string | null;
    batch_id: string | null;
  }[];
  applyDurationHourly: {
    event_ts: string;
    avg_duration_ms: string;
    max_duration_ms: string;
  }[];
  quarantineByConn: { conn_id: string; quarantined: number }[];
  eventLossMix: { status: string; count: number }[];
  pipelineTables: {
    conn_id: string;
    source_schema: string;
    source_table: string;
    status: string;
    cdc_enabled: boolean;
    needs_full_load: boolean;
    events_24h?: string | number;
    events_5m?: string | number;
    events_inserts_5m?: string | number;
    events_updates_5m?: string | number;
    events_deletes_5m?: string | number;
    kafka_topic?: string | null;
    kafka_partition?: number | null;
    kafka_consumer_lag: string | number;
    capture_status: string | null;
    apply_lag_seconds?: number | null;
  }[];
  topLagTables: {
    conn_id: string;
    source_schema: string;
    source_table: string;
    kafka_consumer_lag: string;
    apply_health_rag: string;
  }[];
  dlqTail: DlqRow[];
  kafkaHourly: {
    event_ts: string;
    conn_id: string;
    kafka_consumer_lag_max: string | number;
    kafka_partition_lag_max: string | number;
    apply_lag_seconds_avg: string | number;
    capture_lag_seconds_avg: string | number;
    events_total: string | number;
  }[];
  applyPositions: {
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
  }[];
  eventsThroughput: {
    event_ts: string;
    events_total: string | number;
    events_inserts: string | number;
    events_updates: string | number;
    events_deletes: string | number;
    events_per_minute_avg: string | number | null;
    duration_ms_avg: string | number;
    kafka_consumer_lag_max: string | number;
    parse_skipped: string | number;
    dedup_skipped: string | number;
    dropped_unrecoverable: string | number;
  }[];
  fullLoadCheckpoints?: FullLoadRow[];
  sliceQuality?: SliceQuality;
  engineCheckpoints?: EngineCheckpointRow[];
}

function liveHealth(row: {
  status: string;
  needs_full_load: boolean;
  cdc_enabled: boolean;
  kafka_consumer_lag: string | number;
  capture_status: string | null;
}): "GREEN" | "AMBER" | "RED" {
  const lag = Number(row.kafka_consumer_lag ?? 0);
  if (row.status === "error" || row.status === "failed" || row.status === "quarantined") {
    return "RED";
  }
  if (
    row.needs_full_load ||
    lag >= 1000 ||
    (row.capture_status != null && row.capture_status !== "healthy")
  ) {
    return "AMBER";
  }
  if (row.status === "success" || row.cdc_enabled) return "GREEN";
  return "AMBER";
}

const EVENTS_SUBTABS = [
  { id: "overview", label: "Overview" },
  { id: "slices", label: "Apply slices" },
  { id: "exceptions", label: "Exceptions" },
] as const;

type EventsSubTab = (typeof EVENTS_SUBTABS)[number]["id"];

function fmtTs(ts: string) {
  return new Date(ts).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function TabBar<T extends string>({
  tabs,
  active,
  onChange,
  nested,
}: {
  tabs: readonly { id: T; label: string }[];
  active: T;
  onChange: (id: T) => void;
  nested?: boolean;
}) {
  return (
    <div
      className={`flex flex-wrap gap-0 border-b border-border ${nested ? "mt-2" : ""}`}
      role="tablist"
    >
      {tabs.map((tab) => (
        <button
          key={tab.id}
          type="button"
          role="tab"
          aria-selected={active === tab.id}
          onClick={() => onChange(tab.id)}
          className={`border-b-2 px-4 py-2 text-[12px] font-medium transition-colors ${
            active === tab.id
              ? "border-accent text-accent"
              : "border-transparent text-foreground-muted hover:text-foreground-secondary"
          }`}
        >
          {tab.label}
        </button>
      ))}
    </div>
  );
}

function EmptyChart({ label }: { label: string }) {
  return (
    <p className="flex h-full min-h-[10rem] items-center justify-center font-mono text-[11px] text-foreground-muted">
      {label}
    </p>
  );
}

function buildIudSeries(data: OpsPayload["eventsHourly"]) {
  const acc = new Map<string, { hour: string; inserts: number; updates: number; deletes: number }>();
  for (const row of data) {
    const hour = fmtTs(row.event_ts);
    const cur = acc.get(hour) ?? { hour, inserts: 0, updates: 0, deletes: 0 };
    cur.inserts += Number(row.events_inserts ?? 0);
    cur.updates += Number(row.events_updates ?? 0);
    cur.deletes += Number(row.events_deletes ?? 0);
    acc.set(hour, cur);
  }
  return Array.from(acc.values()).slice(-24);
}

function buildEventsByConn(data: OpsPayload["eventsHourly"]) {
  const acc = new Map<string, number>();
  for (const row of data) {
    acc.set(row.conn_id, (acc.get(row.conn_id) ?? 0) + Number(row.events_total ?? 0));
  }
  return Array.from(acc.entries()).map(([conn, events]) => ({ conn, events }));
}

export function OpsDashboard({ view }: { view: OpsView }) {
  const [eventsSubTab, setEventsSubTab] = useState<EventsSubTab>("overview");

  const { data } = usePolling<OpsPayload>(
    () => fetch("/api/ops").then((r) => r.json()),
    60_000,
  );

  if (!data?.kpis) {
    return (
      <div className="space-y-3">
        <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
          {[1, 2, 3, 4].map((i) => (
            <div key={i} className="panel h-[72px] animate-pulse bg-surface-muted" />
          ))}
        </div>
      </div>
    );
  }

  const stackedEvents = buildIudSeries(data.eventsHourly);
  const eventsByConn = buildEventsByConn(data.eventsHourly);

  const liveRows = (data.pipelineTables ?? []).map((row) => ({
    ...row,
    rag: liveHealth(row),
  }));
  const liveGreen = liveRows.filter((row) => row.rag === "GREEN").length;
  const liveWarning = liveRows.filter((row) => row.rag === "AMBER").length;
  const liveRed = liveRows.filter((row) => row.rag === "RED").length;

  const messages24h = liveRows.reduce((sum, r) => sum + Number(r.events_24h ?? 0), 0);
  const messages5m = liveRows.reduce((sum, r) => sum + Number(r.events_5m ?? 0), 0);
  const tablesWithLag = liveRows.filter((r) => Number(r.kafka_consumer_lag ?? 0) > 0).length;
  const kafkaTopics = new Set(
    liveRows.map((r) => r.kafka_topic).filter((t): t is string => Boolean(t)),
  ).size;
  const lagByTable = liveRows
    .map((r) => ({
      table: `${r.source_schema}.${r.source_table}`,
      lag: Number(r.kafka_consumer_lag ?? 0),
    }))
    .sort((a, b) => b.lag - a.lag)
    .slice(0, 12);

  const events3dTotal = eventsByConn.reduce((sum, r) => sum + r.events, 0);
  const events3dIud = stackedEvents.reduce(
    (acc, r) => ({
      inserts: acc.inserts + r.inserts,
      updates: acc.updates + r.updates,
      deletes: acc.deletes + r.deletes,
    }),
    { inserts: 0, updates: 0, deletes: 0 },
  );

  const redSlices = data.applyTail.filter((r) => r.apply_health_rag === "RED").length;
  const eventsInView = data.applyTail.reduce(
    (sum, r) => sum + Number(r.events_total ?? 0),
    0,
  );
  const insertsInView = data.applyTail.reduce(
    (sum, r) => sum + Number(r.events_inserts ?? 0),
    0,
  );
  const updatesInView = data.applyTail.reduce(
    (sum, r) => sum + Number(r.events_updates ?? 0),
    0,
  );
  const deletesInView = data.applyTail.reduce(
    (sum, r) => sum + Number(r.events_deletes ?? 0),
    0,
  );

  const positions = data.applyPositions ?? [];
  const maxApplyLag = positions.reduce((m, p) => Math.max(m, Number(p.apply_lag_seconds ?? 0)), 0);
  // Stale = real apply backlog status — not "quiet table, last event was hours ago".
  const staleApply = positions.filter((p) => {
    const status = String(p.status ?? "").toLowerCase();
    return status === "stale" || status === "lagging" || Number(p.apply_lag_seconds ?? 0) > 0;
  }).length;
  const kafkaLagSeries = (() => {
    const byHour = new Map<string, { hour: string; consumer: number; partition: number; apply: number; events: number }>();
    for (const row of data.kafkaHourly ?? []) {
      const hour = fmtTs(row.event_ts);
      const cur = byHour.get(hour) ?? { hour, consumer: 0, partition: 0, apply: 0, events: 0 };
      cur.consumer = Math.max(cur.consumer, Number(row.kafka_consumer_lag_max ?? 0));
      cur.partition = Math.max(cur.partition, Number(row.kafka_partition_lag_max ?? 0));
      cur.apply = Math.max(cur.apply, Number(row.apply_lag_seconds_avg ?? 0));
      cur.events += Number(row.events_total ?? 0);
      byHour.set(hour, cur);
    }
    return Array.from(byHour.values()).slice(-48);
  })();
  /** Consumer lag msgs over time — one series per conn_id. */
  const kafkaLagByConn = (() => {
    const byHour = new Map<string, Record<string, string | number>>();
    const conns = new Set<string>();
    for (const row of data.kafkaHourly ?? []) {
      const hour = fmtTs(row.event_ts);
      const conn = row.conn_id || "unknown";
      conns.add(conn);
      const cur = byHour.get(hour) ?? { hour };
      cur[conn] = Math.max(Number(cur[conn] ?? 0), Number(row.kafka_consumer_lag_max ?? 0));
      byHour.set(hour, cur);
    }
    return {
      series: Array.from(byHour.values()).slice(-48),
      conns: Array.from(conns).sort(),
    };
  })();
  const lagByConnNow = (() => {
    const m = new Map<string, number>();
    for (const row of liveRows) {
      const lag = Number(row.kafka_consumer_lag ?? 0);
      m.set(row.conn_id, (m.get(row.conn_id) ?? 0) + lag);
    }
    return Array.from(m.entries())
      .map(([conn, lag]) => ({ conn, lag }))
      .sort((a, b) => b.lag - a.lag || a.conn.localeCompare(b.conn));
  })();
  const throughputSeries = (data.eventsThroughput ?? []).slice(-48).map((r) => ({
    hour: fmtTs(r.event_ts),
    events: Number(r.events_total ?? 0),
    epm: Number(r.events_per_minute_avg ?? 0),
    lag: Number(r.kafka_consumer_lag_max ?? 0),
    duration: Number(r.duration_ms_avg ?? 0),
    parse: Number(r.parse_skipped ?? 0),
    dedup: Number(r.dedup_skipped ?? 0),
  }));
  const parseSkipped3d = throughputSeries.reduce((s, r) => s + r.parse, 0);
  const dedupSkipped3d = throughputSeries.reduce((s, r) => s + r.dedup, 0);
  const peakEpm = throughputSeries.reduce((m, r) => Math.max(m, r.epm), 0);

  return (
    <>
      <PageMeta label={view === "kafka" ? "Kafka" : "Events"} />

      <div className="space-y-1">
          {view === "kafka" ? (
            <div className="space-y-6">
              <div className="space-y-2.5">
                <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                  Consumer — lag and health
                </p>
                <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
                  <StatCard compact label="Green" value={String(liveGreen)} deltaTone="success" />
                  <StatCard
                    compact
                    label="Warning"
                    value={String(liveWarning)}
                    deltaTone={liveWarning > 0 ? "warning" : "success"}
                  />
                  <StatCard
                    compact
                    label="Red"
                    value={String(liveRed)}
                    deltaTone={liveRed > 0 ? "error" : "success"}
                  />
                  <StatCard
                    compact
                    label="Total Kafka lag"
                    value={String(data.kpis.totalKafkaLag)}
                    deltaTone={data.kpis.totalKafkaLag > 0 ? "warning" : "success"}
                  />
                </div>
              </div>

              <div className="space-y-2.5">
                <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                  Throughput & position
                </p>
                <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
                  <StatCard compact label="Msgs 24h" value={String(messages24h)} deltaTone="neutral" />
                  <StatCard
                    compact
                    label="Msgs 5m"
                    value={String(messages5m)}
                    deltaTone={messages5m > 0 ? "success" : "neutral"}
                  />
                  <StatCard compact label="Topics" value={String(kafkaTopics)} deltaTone="neutral" />
                  <StatCard
                    compact
                    label="Max apply lag"
                    value={`${maxApplyLag}s`}
                    deltaTone={maxApplyLag > 60 ? "warning" : "success"}
                  />
                  <StatCard
                    compact
                    label="Tables with lag"
                    value={String(tablesWithLag)}
                    deltaTone={tablesWithLag > 0 ? "warning" : "success"}
                  />
                  <StatCard
                    compact
                    label="Stale apply (>15m)"
                    value={String(staleApply)}
                    deltaTone={staleApply > 0 ? "warning" : "success"}
                  />
                  <StatCard
                    compact
                    label="Positions"
                    value={String(positions.length)}
                    deltaTone="neutral"
                  />
                  <StatCard
                    compact
                    label="Partitions"
                    value={String(new Set(positions.map((p) => `${p.kafka_topic}:${p.kafka_partition}`)).size)}
                    deltaTone="neutral"
                  />
                </div>
              </div>

              <div className="space-y-2.5">
                <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                  Kafka lag by connection — now
                </p>
                <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
                  {lagByConnNow.length > 0 ? (
                    lagByConnNow.map((row) => (
                      <StatCard
                        key={row.conn}
                        compact
                        label={row.conn}
                        value={`${row.lag} msgs`}
                        deltaTone={row.lag > 0 ? "warning" : "success"}
                      />
                    ))
                  ) : (
                    <StatCard compact label="No connections" value="—" deltaTone="neutral" />
                  )}
                </div>
              </div>

              <div className="space-y-2.5">
                <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                  Trends — lag and volume
                </p>
                <div className="grid gap-4 xl:grid-cols-2">
                  <section className="panel">
                    <div className="panel-header py-2">
                      <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                        Consumer lag by conn (msgs)
                      </p>
                      <p className="mt-0.5 text-[11px] text-foreground-secondary">
                        One line per connection — Kafka backlog over time
                      </p>
                    </div>
                    <div className="panel-body h-56">
                      {kafkaLagByConn.series.length > 0 && kafkaLagByConn.conns.length > 0 ? (
                        <ResponsiveContainer width="100%" height="100%">
                          <LineChart data={kafkaLagByConn.series}>
                            <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                            <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                            <Tooltip {...chartTooltip} />
                            <Legend wrapperStyle={{ fontSize: 10 }} />
                            {kafkaLagByConn.conns.map((conn, i) => (
                              <Line
                                key={conn}
                                type="monotone"
                                dataKey={conn}
                                name={conn}
                                stroke={CHART.series[i % CHART.series.length]}
                                dot={false}
                                strokeWidth={1.5}
                              />
                            ))}
                          </LineChart>
                        </ResponsiveContainer>
                      ) : (
                        <EmptyChart label="no lag samples yet" />
                      )}
                    </div>
                  </section>

                  <section className="panel">
                    <div className="panel-header py-2">
                      <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                        Apply lag (s) & events / hour
                      </p>
                      <p className="mt-0.5 text-[11px] text-foreground-secondary">
                        Apply lag only when Kafka has backlog
                      </p>
                    </div>
                    <div className="panel-body h-56">
                      {kafkaLagSeries.length > 0 ? (
                        <ResponsiveContainer width="100%" height="100%">
                          <LineChart data={kafkaLagSeries}>
                            <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                            <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                            <Tooltip {...chartTooltip} />
                            <Legend wrapperStyle={{ fontSize: 10 }} />
                            <Line type="monotone" dataKey="apply" name="apply lag s" stroke={CHART.warning} dot={false} strokeWidth={1.5} />
                            <Line type="monotone" dataKey="events" name="events" stroke={CHART.accent} dot={false} strokeWidth={1.5} />
                            <Line type="monotone" dataKey="consumer" name="consumer lag" stroke={CHART.series[2]} dot={false} strokeWidth={1.5} />
                          </LineChart>
                        </ResponsiveContainer>
                      ) : (
                        <EmptyChart label="no apply samples yet" />
                      )}
                    </div>
                  </section>
                </div>
              </div>

              <div className="space-y-2.5">
                <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                  Lag by table
                </p>
                <section className="panel">
                  <div className="panel-header py-2">
                    <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                      Consumer lag (msgs)
                    </p>
                  </div>
                  <div className="panel-body h-48">
                    {lagByTable.some((r) => r.lag > 0) ? (
                      <ResponsiveContainer width="100%" height="100%">
                        <BarChart data={lagByTable.filter((r) => r.lag > 0)} layout="vertical" margin={{ left: 8 }}>
                          <XAxis type="number" tick={chartAxisTick} axisLine={false} tickLine={false} />
                          <YAxis
                            type="category"
                            dataKey="table"
                            width={120}
                            tick={chartAxisTick}
                            axisLine={false}
                            tickLine={false}
                          />
                          <Tooltip {...chartTooltip} />
                          <Bar dataKey="lag" fill={CHART.accent} radius={[0, 6, 6, 0]} />
                        </BarChart>
                      </ResponsiveContainer>
                    ) : (
                      <EmptyChart label="all consumers caught up — lag 0 is healthy" />
                    )}
                  </div>
                </section>
              </div>

              <CaptureDetailPanel rows={data.captureLag ?? []} />

              <EngineCheckpointsPanel rows={data.engineCheckpoints ?? []} />

              {(data.fullLoadCheckpoints?.length ?? 0) > 0 ? (
                <FullLoadPanel rows={data.fullLoadCheckpoints!} />
              ) : null}

              <TopicPositionsPanel rows={positions} />

              <TableHealthPanel
                rows={liveRows}
                subtitle="Green = caught up · Warning = lag or load pending · Msgs = applied volume"
                rich
              />
            </div>
          ) : null}

          {view === "events" ? (
            <div className="space-y-4">
              <TabBar tabs={EVENTS_SUBTABS} active={eventsSubTab} onChange={setEventsSubTab} />

              {eventsSubTab === "overview" ? (
                <div className="space-y-6 pt-3">
                  <div className="space-y-2.5">
                    <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                      Volume — last 3 days
                    </p>
                    <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
                      <StatCard compact label="Events total" value={String(events3dTotal)} deltaTone="neutral" />
                      <StatCard compact label="Inserts" value={String(events3dIud.inserts)} deltaTone="success" />
                      <StatCard compact label="Updates" value={String(events3dIud.updates)} deltaTone="neutral" />
                      <StatCard compact label="Deletes" value={String(events3dIud.deletes)} deltaTone="warning" />
                      <StatCard compact label="Peak events/min" value={String(peakEpm)} deltaTone="neutral" />
                      <StatCard
                        compact
                        label="Parse skipped"
                        value={String(parseSkipped3d)}
                        deltaTone={parseSkipped3d > 0 ? "warning" : "success"}
                      />
                      <StatCard
                        compact
                        label="Dedup skipped"
                        value={String(dedupSkipped3d)}
                        deltaTone="neutral"
                      />
                      <StatCard
                        compact
                        label="Dropped 24h"
                        value={String(data.kpis.droppedUnrecoverable24h ?? 0)}
                        deltaTone={(data.kpis.droppedUnrecoverable24h ?? 0) > 0 ? "warning" : "success"}
                      />
                    </div>
                  </div>

                  <div className="space-y-2.5">
                    <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                      Trends — by conn, cost, and lag
                    </p>
                    <div className="grid gap-4 xl:grid-cols-2">
                      <section className="panel">
                        <div className="panel-header py-2">
                          <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                            Events total by conn
                          </p>
                        </div>
                        <div className="panel-body h-52">
                          {eventsByConn.length > 0 ? (
                            <ResponsiveContainer width="100%" height="100%">
                              <BarChart data={eventsByConn}>
                                <XAxis dataKey="conn" tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <Tooltip {...chartTooltip} />
                                <Bar dataKey="events" fill={CHART.accent} radius={[6, 6, 0, 0]} />
                              </BarChart>
                            </ResponsiveContainer>
                          ) : (
                            <EmptyChart label="no events" />
                          )}
                        </div>
                      </section>

                      <section className="panel">
                        <div className="panel-header py-2">
                          <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                            Apply duration avg / hour
                          </p>
                        </div>
                        <div className="panel-body h-52">
                          {(data.applyDurationHourly?.length ?? 0) > 0 ? (
                            <ResponsiveContainer width="100%" height="100%">
                              <LineChart
                                data={(data.applyDurationHourly ?? []).slice(-48).map((r) => ({
                                  hour: fmtTs(r.event_ts),
                                  avg: Number(r.avg_duration_ms),
                                  max: Number(r.max_duration_ms),
                                }))}
                              >
                                <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <Tooltip {...chartTooltip} />
                                <Legend wrapperStyle={{ fontSize: 10 }} />
                                <Line type="monotone" dataKey="avg" name="avg ms" stroke={CHART.accent} dot={false} strokeWidth={1.5} />
                                <Line type="monotone" dataKey="max" name="max ms" stroke={CHART.series[2]} dot={false} strokeWidth={1.5} />
                              </LineChart>
                            </ResponsiveContainer>
                          ) : (
                            <EmptyChart label="no apply duration samples" />
                          )}
                        </div>
                      </section>
                    </div>

                    <div className="grid gap-4 xl:grid-cols-2">
                      <section className="panel">
                        <div className="panel-header py-2">
                          <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                            Events / hour & consumer lag
                          </p>
                        </div>
                        <div className="panel-body h-52">
                          {throughputSeries.length > 0 ? (
                            <ResponsiveContainer width="100%" height="100%">
                              <LineChart data={throughputSeries}>
                                <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <Tooltip {...chartTooltip} />
                                <Legend wrapperStyle={{ fontSize: 10 }} />
                                <Line type="monotone" dataKey="events" name="events" stroke={CHART.accent} dot={false} strokeWidth={1.5} />
                                <Line type="monotone" dataKey="lag" name="kafka lag" stroke={CHART.warning} dot={false} strokeWidth={1.5} />
                              </LineChart>
                            </ResponsiveContainer>
                          ) : (
                            <EmptyChart label="no throughput samples" />
                          )}
                        </div>
                      </section>

                      <section className="panel">
                        <div className="panel-header py-2">
                          <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                            Events / min (avg) & duration
                          </p>
                        </div>
                        <div className="panel-body h-52">
                          {throughputSeries.length > 0 ? (
                            <ResponsiveContainer width="100%" height="100%">
                              <LineChart data={throughputSeries}>
                                <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                                <Tooltip {...chartTooltip} />
                                <Legend wrapperStyle={{ fontSize: 10 }} />
                                <Line type="monotone" dataKey="epm" name="events/min" stroke={CHART.accent} dot={false} strokeWidth={1.5} />
                                <Line type="monotone" dataKey="duration" name="avg ms" stroke={CHART.series[2]} dot={false} strokeWidth={1.5} />
                              </LineChart>
                            </ResponsiveContainer>
                          ) : (
                            <EmptyChart label="no rate samples" />
                          )}
                        </div>
                      </section>
                    </div>
                  </div>

                  <div className="space-y-2.5">
                    <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                      DML mix — I / U / D over time
                    </p>
                    <section className="panel">
                      <div className="panel-header py-2">
                        <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                          Events I/U/D stacked
                        </p>
                      </div>
                      <div className="panel-body h-52">
                        {stackedEvents.length > 0 ? (
                          <ResponsiveContainer width="100%" height="100%">
                            <BarChart data={stackedEvents}>
                              <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                              <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                              <Tooltip {...chartTooltip} />
                              <Legend wrapperStyle={{ fontSize: 10 }} />
                              <Bar dataKey="inserts" stackId="dml" fill={CHART.dml.insert} />
                              <Bar dataKey="updates" stackId="dml" fill={CHART.dml.update} />
                              <Bar dataKey="deletes" stackId="dml" fill={CHART.dml.delete} />
                            </BarChart>
                          </ResponsiveContainer>
                        ) : (
                          <EmptyChart label="no DML volume" />
                        )}
                      </div>
                    </section>
                  </div>
                </div>
              ) : null}

              {eventsSubTab === "slices" ? (
                <div className="space-y-6 pt-3">
                  <SliceQualityStrip quality={data.sliceQuality} />

                  <div className="space-y-2.5">
                    <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                      Apply slices — recent batches
                    </p>
                    <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-6">
                      <StatCard compact label="Events in view" value={String(eventsInView)} deltaTone="neutral" />
                      <StatCard compact label="Inserts" value={String(insertsInView)} deltaTone="success" />
                      <StatCard compact label="Updates" value={String(updatesInView)} deltaTone="neutral" />
                      <StatCard compact label="Deletes" value={String(deletesInView)} deltaTone="warning" />
                      <StatCard
                        compact
                        label="RED slices"
                        value={String(redSlices)}
                        deltaTone={redSlices > 0 ? "error" : "success"}
                      />
                      <StatCard compact label="Slices loaded" value={String(data.applyTail.length)} deltaTone="neutral" />
                    </div>
                  </div>

                  <ApplySliceTailPanel rows={data.applyTail} />
                </div>
              ) : null}

              {eventsSubTab === "exceptions" ? (
                <div className="space-y-6 pt-3">
                  <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
                    <StatCard
                      compact
                      label="DLQ parked"
                      value={String(data.kpis.dlqParked)}
                      deltaTone={data.kpis.dlqParked > 0 ? "error" : "success"}
                    />
                    <StatCard
                      compact
                      label="Needs full load"
                      value={String(data.kpis.needsFullLoad)}
                      deltaTone={data.kpis.needsFullLoad > 0 ? "warning" : "success"}
                    />
                    <StatCard
                      compact
                      label="Quarantined"
                      value={String(data.kpis.quarantinedTables)}
                      deltaTone={data.kpis.quarantinedTables > 0 ? "error" : "success"}
                    />
                    <StatCard
                      compact
                      label="Capture unhealthy"
                      value={String(data.kpis.captureUnhealthy)}
                      deltaTone={data.kpis.captureUnhealthy > 0 ? "warning" : "success"}
                    />
                  </div>
                  <DlqPanel rows={data.dlqTail ?? []} />
                  <FullLoadPanel rows={data.fullLoadCheckpoints ?? []} />
                  <GapEventsPanel rows={data.gapEvents ?? []} />
                </div>
              ) : null}
            </div>
          ) : null}
      </div>
    </>
  );
}
