"use client";

import Link from "next/link";
import {
  Bar,
  BarChart,
  Cell,
  Legend,
  Line,
  LineChart,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { PageMeta } from "./DashboardShell";
import { StatCard } from "./StatCard";
import { usePolling } from "@/lib/use-polling";
import { CHART, chartAxisTick, chartTooltip } from "@/lib/chart-theme";
import {
  CaptureDetailPanel,
  DlqPanel,
  FullLoadPanel,
  SliceQualityStrip,
  TableHealthPanel,
  type CaptureLagRow,
  type DlqRow,
  type FullLoadRow,
  type SliceQuality,
} from "./OpsDataPanels";

interface OpsHomePayload {
  kpis: {
    connections: number;
    cdcReady: number;
    needsFullLoad: number;
    quarantinedTables: number;
    dlqParked: number;
    captureUnhealthy: number;
    maxCaptureLag: number;
    totalKafkaLag: number;
    errors24h: number;
  };
  eventsHourly: {
    event_ts: string;
    conn_id: string;
    events_total: string;
  }[];
  captureLag: CaptureLagRow[];
  pipelineTables: {
    conn_id: string;
    source_schema: string;
    source_table: string;
    status: string;
    cdc_enabled: boolean;
    needs_full_load: boolean;
    kafka_consumer_lag: string | number;
    capture_status: string | null;
  }[];
  gapEvents: {
    gap_id: number;
    detected_at: string;
    conn_id: string;
    gap_side: string;
    gap_kind: string;
    remediation: string;
    detail: string | null;
  }[];
  fullLoadCheckpoints?: FullLoadRow[];
  dlqTail?: DlqRow[];
  sliceQuality?: SliceQuality;
}

function liveHealth(row: OpsHomePayload["pipelineTables"][number]): "GREEN" | "AMBER" | "RED" {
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

function fmtTs(ts: string) {
  return new Date(ts).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function buildEventSeries(data: OpsHomePayload["eventsHourly"]) {
  const byHour = new Map<string, Record<string, number | string>>();
  for (const row of data) {
    const hour = fmtTs(row.event_ts);
    const bucket = byHour.get(hour) ?? { hour, total: 0 };
    bucket.total = Number(bucket.total) + Number(row.events_total ?? 0);
    bucket[row.conn_id] = Number(bucket[row.conn_id] ?? 0) + Number(row.events_total ?? 0);
    byHour.set(hour, bucket);
  }
  const series = Array.from(byHour.values()).slice(-48);
  const connIds = [...new Set(data.map((r) => r.conn_id))].slice(0, 6);
  return { series, connIds };
}

export function HomeDashboard() {
  const { data } = usePolling<OpsHomePayload>(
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

  const liveRows = (data.pipelineTables ?? []).map((row) => ({
    ...row,
    rag: liveHealth(row),
  }));
  const liveGreen = liveRows.filter((r) => r.rag === "GREEN").length;
  const liveWarning = liveRows.filter((r) => r.rag === "AMBER").length;
  const liveRed = liveRows.filter((r) => r.rag === "RED").length;
  const ragMix = [
    { name: "GREEN", value: liveGreen },
    { name: "AMBER", value: liveWarning },
    { name: "RED", value: liveRed },
  ].filter((r) => r.value > 0);
  const { series: eventSeries, connIds } = buildEventSeries(data.eventsHourly ?? []);

  return (
    <>
      <PageMeta
        label="Home"
        meta={
          <span className="text-[11px] text-foreground-muted">
            Sync health at a glance
          </span>
        }
      />

      <div className="space-y-6">
        <div className="space-y-2.5">
          <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
            Pulse — is sync healthy now?
          </p>
          <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
            <StatCard compact label="Ready" value={String(data.kpis.cdcReady)} deltaTone="neutral" />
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
          </div>
        </div>

        <div className="space-y-2.5">
          <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
            Exceptions — only what needs a look
          </p>
          <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
            <StatCard
              compact
              label="Quarantined"
              value={String(data.kpis.quarantinedTables ?? 0)}
              deltaTone={(data.kpis.quarantinedTables ?? 0) > 0 ? "error" : "success"}
            />
            <StatCard
              compact
              label="DLQ parked"
              value={String(data.kpis.dlqParked ?? 0)}
              deltaTone={(data.kpis.dlqParked ?? 0) > 0 ? "error" : "success"}
            />
            <StatCard
              compact
              label="Capture unhealthy"
              value={String(data.kpis.captureUnhealthy ?? 0)}
              deltaTone={(data.kpis.captureUnhealthy ?? 0) > 0 ? "warning" : "success"}
            />
            <StatCard
              compact
              label="Max capture lag"
              value={`${data.kpis.maxCaptureLag ?? 0}s`}
              deltaTone={(data.kpis.maxCaptureLag ?? 0) > 60 ? "warning" : "success"}
            />
          </div>
        </div>

        {(data.gapEvents?.length ?? 0) > 0 ? (
          <section className="panel overflow-hidden">
            <div className="panel-header py-2">
              <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                Gap events
              </p>
            </div>
            <div className="overflow-x-auto">
              <table className="w-full font-mono text-[11px]">
                <thead>
                  <tr className="border-b border-border text-left text-foreground-muted">
                    <th className="px-4 py-2">When</th>
                    <th className="px-4 py-2">Conn</th>
                    <th className="px-4 py-2">Kind</th>
                    <th className="px-4 py-2">Remediation</th>
                    <th className="px-4 py-2">Detail</th>
                  </tr>
                </thead>
                <tbody>
                  {data.gapEvents.slice(0, 8).map((row) => (
                    <tr key={row.gap_id} className="border-b border-border/60">
                      <td className="whitespace-nowrap px-4 py-2">{fmtTs(row.detected_at)}</td>
                      <td className="px-4 py-2">{row.conn_id}</td>
                      <td className="px-4 py-2">{row.gap_kind}</td>
                      <td className="px-4 py-2">{row.remediation}</td>
                      <td className="max-w-xs truncate px-4 py-2 text-foreground-secondary">
                        {row.detail ?? "—"}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        ) : null}

        <SliceQualityStrip quality={data.sliceQuality} />

        {(data.dlqTail?.length ?? 0) > 0 ? <DlqPanel rows={data.dlqTail!.slice(0, 12)} /> : null}

        {(data.fullLoadCheckpoints?.length ?? 0) > 0 ? (
          <FullLoadPanel rows={data.fullLoadCheckpoints!} />
        ) : null}

        {(data.captureLag?.length ?? 0) > 0 ? (
          <CaptureDetailPanel rows={data.captureLag} />
        ) : null}

        <div className="space-y-2.5">
          <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
            Trends — volume and lag
          </p>
          <div className="grid gap-4 xl:grid-cols-3">
            <section className="panel xl:col-span-2">
              <div className="panel-header py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                  Events / hour by conn
                </p>
              </div>
              <div className="panel-body h-52">
                {eventSeries.length > 0 ? (
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart data={eventSeries}>
                      <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                      <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                      <Tooltip {...chartTooltip} />
                      <Legend wrapperStyle={{ fontSize: 10 }} />
                      {connIds.map((conn, i) => (
                        <Line
                          key={conn}
                          type="monotone"
                          dataKey={conn}
                          stroke={CHART.series[i % CHART.series.length]}
                          dot={false}
                          strokeWidth={1.5}
                        />
                      ))}
                    </LineChart>
                  </ResponsiveContainer>
                ) : (
                  <p className="flex h-full items-center justify-center text-[12px] text-foreground-muted">
                    no events in range
                  </p>
                )}
              </div>
            </section>

            <section className="panel">
              <div className="panel-header py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                  RAG mix now
                </p>
              </div>
              <div className="panel-body h-52">
                {ragMix.length > 0 ? (
                  <ResponsiveContainer width="100%" height="100%">
                    <PieChart>
                      <Pie data={ragMix} dataKey="value" nameKey="name" innerRadius={40} outerRadius={68}>
                        {ragMix.map((entry) => (
                          <Cell
                            key={entry.name}
                            fill={CHART.rag[entry.name as keyof typeof CHART.rag] ?? CHART.rag.UNKNOWN}
                          />
                        ))}
                      </Pie>
                      <Tooltip {...chartTooltip} />
                      <Legend
                        verticalAlign="bottom"
                        height={28}
                        iconType="square"
                        iconSize={8}
                        wrapperStyle={{ fontSize: 11, paddingTop: 4 }}
                        formatter={(value) =>
                          value === "AMBER"
                            ? "Warning"
                            : value === "GREEN"
                              ? "Green"
                              : value === "RED"
                                ? "Red"
                                : String(value)
                        }
                      />
                    </PieChart>
                  </ResponsiveContainer>
                ) : (
                  <p className="flex h-full items-center justify-center text-[12px] text-foreground-muted">
                    no health samples
                  </p>
                )}
              </div>
            </section>
          </div>

          <div className="grid gap-4 xl:grid-cols-2">
            <section className="panel">
              <div className="panel-header py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                  Capture lag by conn
                </p>
              </div>
              <div className="panel-body h-48">
                {data.captureLag.length > 0 ? (
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={data.captureLag} layout="vertical" margin={{ left: 8 }}>
                      <XAxis type="number" tick={chartAxisTick} axisLine={false} tickLine={false} />
                      <YAxis
                        type="category"
                        dataKey="conn_id"
                        width={72}
                        tick={chartAxisTick}
                        axisLine={false}
                        tickLine={false}
                      />
                      <Tooltip {...chartTooltip} />
                      <Bar dataKey="capture_lag_seconds" fill={CHART.accent} radius={[0, 6, 6, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                ) : (
                  <p className="flex h-full items-center justify-center text-[12px] text-foreground-muted">
                    no capture positions
                  </p>
                )}
              </div>
            </section>

            <section className="panel overflow-hidden">
              <div className="panel-header py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                  Jump to
                </p>
              </div>
              <div className="grid gap-2 p-4 sm:grid-cols-2">
                <Link href="/dashboard/kafka" className="rounded-xl bg-surface-muted/80 px-4 py-3 transition-colors hover:bg-accent-subtle">
                  <p className="text-[13px] font-semibold text-foreground">Kafka</p>
                  <p className="mt-0.5 text-[11px] text-foreground-muted">
                    Lag {data.kpis.totalKafkaLag} msgs
                  </p>
                </Link>
                <Link href="/dashboard/events" className="rounded-xl bg-surface-muted/80 px-4 py-3 transition-colors hover:bg-accent-subtle">
                  <p className="text-[13px] font-semibold text-foreground">Events</p>
                  <p className="mt-0.5 text-[11px] text-foreground-muted">Volume & apply slices</p>
                </Link>
                <Link href="/dashboard/catalog" className="rounded-xl bg-surface-muted/80 px-4 py-3 transition-colors hover:bg-accent-subtle">
                  <p className="text-[13px] font-semibold text-foreground">Catalog</p>
                  <p className="mt-0.5 text-[11px] text-foreground-muted">
                    {data.kpis.cdcReady} CDC ready
                  </p>
                </Link>
                <Link href="/dashboard/logs" className="rounded-xl bg-surface-muted/80 px-4 py-3 transition-colors hover:bg-accent-subtle">
                  <p className="text-[13px] font-semibold text-foreground">Logs</p>
                  <p className="mt-0.5 text-[11px] text-foreground-muted">
                    {data.kpis.errors24h} errors (24h)
                  </p>
                </Link>
              </div>
            </section>
          </div>
        </div>

        <TableHealthPanel
          rows={liveRows.slice(0, 8)}
          title="Table health snapshot"
          catalogLink
        />
      </div>
    </>
  );
}
