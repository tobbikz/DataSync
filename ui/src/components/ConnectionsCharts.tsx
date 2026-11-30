"use client";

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
import { CHART, chartAxisTick, chartTooltip } from "@/lib/chart-theme";

interface OpsSlice {
  eventsHourly?: {
    event_ts: string;
    conn_id: string;
    events_total: string;
  }[];
  pipelineTables?: {
    conn_id: string;
    events_24h?: string | number;
    events_5m?: string | number;
    kafka_consumer_lag?: string | number;
  }[];
  kpis?: {
    totalKafkaLag?: number;
  };
}

function fmtHour(ts: string) {
  return new Date(ts).toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function EmptyChart({ label }: { label: string }) {
  return (
    <p className="flex h-full min-h-[10rem] items-center justify-center text-[12px] text-foreground-muted">
      {label}
    </p>
  );
}

export function ConnectionsCharts({ aliases }: { aliases: string[] }) {
  const { data } = usePolling<OpsSlice>(
    () => fetch("/api/ops").then((r) => r.json()),
    60_000,
  );

  const aliasSet = new Set(aliases);
  const hourly = (data?.eventsHourly ?? []).filter((r) => aliasSet.has(r.conn_id));
  const tables = (data?.pipelineTables ?? []).filter((r) => aliasSet.has(r.conn_id));

  const byHour = new Map<string, Record<string, number | string>>();
  for (const row of hourly) {
    const hour = fmtHour(row.event_ts);
    const bucket = byHour.get(hour) ?? { hour };
    bucket[row.conn_id] =
      Number(bucket[row.conn_id] ?? 0) + Number(row.events_total ?? 0);
    byHour.set(hour, bucket);
  }
  const eventSeries = Array.from(byHour.values()).slice(-48);
  const connIds = [...new Set(hourly.map((r) => r.conn_id))].slice(0, 6);

  const eventsByConn = aliases.map((conn) => {
    const rows = tables.filter((t) => t.conn_id === conn);
    const events24h = rows.reduce((s, r) => s + Number(r.events_24h ?? 0), 0);
    const lag = rows.reduce((s, r) => s + Number(r.kafka_consumer_lag ?? 0), 0);
    return { conn, events24h, lag };
  });

  const msgs24h = eventsByConn.reduce((s, r) => s + r.events24h, 0);
  const msgs5m = tables.reduce((s, r) => s + Number(r.events_5m ?? 0), 0);
  const totalLag =
    data?.kpis?.totalKafkaLag ??
    eventsByConn.reduce((s, r) => s + r.lag, 0);
  const tablesLive = tables.filter((t) => Number(t.events_5m ?? 0) > 0).length;

  if (aliases.length === 0) return null;

  return (
    <div className="space-y-4">
      <div className="space-y-2.5">
        <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
          Throughput — sources in view
        </p>
        <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
          <StatCard compact label="Msgs 24h" value={String(msgs24h)} deltaTone="neutral" />
          <StatCard
            compact
            label="Msgs 5m"
            value={String(msgs5m)}
            deltaTone={msgs5m > 0 ? "success" : "neutral"}
          />
          <StatCard
            compact
            label="Kafka lag"
            value={String(totalLag)}
            deltaTone={totalLag > 0 ? "warning" : "success"}
          />
          <StatCard
            compact
            label="Tables live"
            value={String(tablesLive)}
            deltaTone={tablesLive > 0 ? "success" : "neutral"}
          />
        </div>
      </div>

      <div className="space-y-2.5">
        <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
          Trends — volume and lag
        </p>
        <div className="grid gap-4 xl:grid-cols-2">
          <section className="panel">
            <div className="panel-header py-2">
              <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                Events / hour by conn
              </p>
            </div>
            <div className="panel-body h-52">
              {eventSeries.length > 0 && connIds.length > 0 ? (
                <ResponsiveContainer width="100%" height="100%">
                  <LineChart data={eventSeries}>
                    <XAxis dataKey="hour" tick={chartAxisTick} axisLine={false} tickLine={false} />
                    <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                    <Tooltip {...chartTooltip} />
                    <Legend wrapperStyle={{ fontSize: 10 }} iconType="square" iconSize={8} />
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
                <EmptyChart label="no events in range" />
              )}
            </div>
          </section>

          <section className="panel">
            <div className="panel-header py-2">
              <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                Events 24h by conn
              </p>
            </div>
            <div className="panel-body h-52">
              {eventsByConn.some((r) => r.events24h > 0) ? (
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={eventsByConn}>
                    <XAxis dataKey="conn" tick={chartAxisTick} axisLine={false} tickLine={false} />
                    <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                    <Tooltip {...chartTooltip} />
                    <Bar dataKey="events24h" name="events 24h" fill={CHART.accent} radius={[6, 6, 0, 0]} />
                  </BarChart>
                </ResponsiveContainer>
              ) : (
                <EmptyChart label="no applied volume yet" />
              )}
            </div>
          </section>
        </div>

        <section className="panel">
          <div className="panel-header py-2">
            <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
              Consumer lag by conn
            </p>
          </div>
          <div className="panel-body h-44">
            {eventsByConn.some((r) => r.lag > 0) ? (
              <ResponsiveContainer width="100%" height="100%">
                <BarChart data={eventsByConn.filter((r) => r.lag > 0)} layout="vertical" margin={{ left: 8 }}>
                  <XAxis type="number" tick={chartAxisTick} axisLine={false} tickLine={false} />
                  <YAxis
                    type="category"
                    dataKey="conn"
                    width={88}
                    tick={chartAxisTick}
                    axisLine={false}
                    tickLine={false}
                  />
                  <Tooltip {...chartTooltip} />
                  <Bar dataKey="lag" name="lag msgs" fill={CHART.accent} radius={[0, 6, 6, 0]} />
                </BarChart>
              </ResponsiveContainer>
            ) : (
              <EmptyChart label="all consumers caught up" />
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
