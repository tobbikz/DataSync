"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { useSearchParams } from "next/navigation";
import {
  Bar,
  BarChart,
  Cell,
  Legend,
  Pie,
  PieChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { Badge } from "./Badge";
import { PageMeta } from "./DashboardShell";
import { Pagination } from "./Pagination";
import { StatCard } from "./StatCard";
import { fmtLag, fmtSeconds, HealthLabel, healthWord } from "./HealthDot";
import { usePolling } from "@/lib/use-polling";
import { PAGE_SIZE } from "@/lib/pagination";
import { CHART, chartAxisTick, chartTooltip, statusFill } from "@/lib/chart-theme";
import type { CatalogDetailResponse, CatalogRow } from "@/lib/catalog-types";

interface CatalogResponse {
  items: CatalogRow[];
  total: number;
}

interface CatalogChartsPayload {
  kpis: {
    connections: number;
    cdcReady: number;
    needsFullLoad: number;
    quarantinedTables: number;
    applyGreen: number;
    applyAmber: number;
    applyRed: number;
  };
  catalogStatus: { status: string; count: number }[];
  engineMix: { db_engine: string; count: number }[];
}

interface ConnectionOption {
  alias: string;
}

const STATUSES = [
  "pending",
  "success",
  "syncing",
  "error",
  "needs_full_load",
  "full_load_in_progress",
  "quarantined",
];

const RAGS = ["RED", "AMBER", "GREEN", "UNKNOWN"];

function buildQuery(
  filters: {
    q: string;
    conn: string;
    status: string;
    rag: string;
    cdc: string;
    quarantined: string;
    needsFullLoad: string;
  },
  page: number,
) {
  const params = new URLSearchParams();
  if (filters.q) params.set("q", filters.q);
  if (filters.conn) params.set("conn", filters.conn);
  if (filters.status) params.set("status", filters.status);
  if (filters.rag) params.set("rag", filters.rag);
  if (filters.cdc) params.set("cdc", filters.cdc);
  if (filters.quarantined) params.set("quarantined", filters.quarantined);
  if (filters.needsFullLoad) params.set("needs_full_load", filters.needsFullLoad);
  params.set("page", String(page));
  params.set("limit", String(PAGE_SIZE));
  return params.toString();
}

function statusLabel(status: string) {
  return status.replaceAll("_", " ");
}

function DetailField({
  label,
  children,
}: {
  label: string;
  children: React.ReactNode;
}) {
  return (
    <div className="rounded-xl bg-surface-muted/70 px-3.5 py-3">
      <dt className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
        {label}
      </dt>
      <dd className="mt-1 break-all font-mono text-[12px] font-medium text-foreground">
        {children}
      </dd>
    </div>
  );
}

function CatalogDetailPanel({
  detail,
  busy,
  onEnable,
  onDisable,
  onReset,
  onUnquarantine,
  onSetScd2,
}: {
  detail: CatalogDetailResponse;
  busy: boolean;
  onEnable: () => void;
  onDisable: () => void;
  onReset: () => void;
  onUnquarantine: () => void;
  onSetScd2: (enabled: boolean) => void;
}) {
  const { catalog, apply_position, recent_stats, recent_logs } = detail;
  // CDC can be live after onboard without capture_during_full_load; that flag is only
  // for capturing changes during a full load, not "is replicating".
  const replicating = catalog.active && catalog.cdc_enabled;
  const isQuarantined =
    catalog.quarantined ||
    String(apply_position?.status ?? "").toLowerCase() === "quarantined";
  const [confirmAction, setConfirmAction] = useState<
    "enable" | "disable" | "history-on" | "history-off" | null
  >(null);

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center gap-2">
        <HealthLabel rag={catalog.health_rag} />
        <span className="tag">{statusLabel(catalog.status)}</span>
        {replicating ? (
          <span className="tag border-success/30 bg-success-subtle text-success">CDC on</span>
        ) : (
          <span className="tag">CDC off</span>
        )}
        {catalog.scd2_enabled ? (
          <span className="tag border-accent/20 bg-accent-subtle text-accent">History on</span>
        ) : null}
        {isQuarantined ? (
          <span className="tag border-error/30 bg-error-subtle text-error">Quarantined</span>
        ) : null}
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <button
          type="button"
          disabled={busy || replicating}
          onClick={() => setConfirmAction("enable")}
          className="btn-primary"
        >
          Enable replication
        </button>
        <button
          type="button"
          disabled={busy || !replicating}
          onClick={() => setConfirmAction("disable")}
          className="btn-danger"
        >
          Disable replication
        </button>
        {catalog.needs_full_load ? (
          <button
            type="button"
            disabled={busy}
            onClick={onReset}
            className="btn-secondary border-warning/40 text-warning"
            title="Re-run enable replication (full-load reboot)"
          >
            Reset
          </button>
        ) : null}
        <button
          type="button"
          disabled={busy || !isQuarantined}
          onClick={onUnquarantine}
          className={
            isQuarantined
              ? "btn-secondary border-error/40 text-error"
              : "btn-secondary opacity-60"
          }
          title={
            isQuarantined
              ? "Clear apply quarantine and resume Kafka apply for this table"
              : "Not quarantined — this clears apply quarantine when a table is parked"
          }
        >
          Unquarantine
        </button>
        {/* Its own switch on purpose: history is independent of whether the table
            replicates, so it can be turned on or off at any time without touching CDC. */}
        <button
          type="button"
          disabled={busy}
          onClick={() =>
            setConfirmAction(catalog.scd2_enabled ? "history-off" : "history-on")
          }
          className="btn-secondary"
          title={
            catalog.scd2_enabled
              ? "Stop saving older versions of each row. Versions already saved stay in the history table."
              : "Save each change, so you can look up what a row used to say."
          }
        >
          {catalog.scd2_enabled ? "Stop keeping history" : "Keep history"}
        </button>
      </div>

      {confirmAction ? (
        <div className="rounded-xl border border-border bg-surface-muted/80 p-4">
          <p className="text-[13px] leading-relaxed text-foreground-secondary">
            {confirmAction === "enable"
              ? "Turn on replication for this table?"
              : confirmAction === "disable"
                ? "Stop replicating this table? Capture and apply will pause until you enable it again."
                : confirmAction === "history-on"
                  ? "Start keeping a history of every row change?"
                  : "Stop keeping history? Existing versions stay saved."}
          </p>
          <div className="mt-4 flex justify-end gap-2">
            <button
              type="button"
              className="btn-secondary"
              disabled={busy}
              onClick={() => setConfirmAction(null)}
            >
              Cancel
            </button>
            <button
              type="button"
              className={
                confirmAction === "disable" || confirmAction === "history-off"
                  ? "btn-danger"
                  : "btn-primary"
              }
              disabled={busy}
              onClick={() => {
                if (confirmAction === "enable") onEnable();
                else if (confirmAction === "disable") onDisable();
                else if (confirmAction === "history-on") onSetScd2(true);
                else onSetScd2(false);
                setConfirmAction(null);
              }}
            >
              Confirm
            </button>
          </div>
        </div>
      ) : null}

      <dl className="grid gap-2.5 sm:grid-cols-2">
        <DetailField label="Health">
          <span className="inline-flex flex-wrap items-center gap-2">
            <HealthLabel rag={catalog.health_rag} />
            {catalog.health_reason ? (
              <span className="font-sans text-[11px] font-normal text-foreground-secondary">
                {catalog.health_reason}
              </span>
            ) : null}
          </span>
        </DetailField>
        {isQuarantined ? (
          <DetailField label="Quarantine">
            <span className="text-error">
              {catalog.quarantine_reason ||
                apply_position?.quarantine_reason ||
                apply_position?.last_error ||
                "Apply parked — use Unquarantine to resume"}
            </span>
          </DetailField>
        ) : null}
        <DetailField label="Capture lag">{fmtSeconds(catalog.capture_lag_seconds)}</DetailField>
        <DetailField label="Apply lag">{fmtSeconds(catalog.apply_lag_seconds)}</DetailField>
        <DetailField label="Kafka lag">{fmtLag(catalog.kafka_lag)} msgs</DetailField>
        <DetailField label="Full load">
          {catalog.last_full_load_at
            ? new Date(catalog.last_full_load_at).toLocaleString()
            : "never"}
          {catalog.needs_full_load ? " · needs reload" : ""}
        </DetailField>
        {apply_position ? (
          <>
            <DetailField label="Position">
              {apply_position.kafka_topic ?? "—"}
              {apply_position.kafka_partition != null
                ? ` p${apply_position.kafka_partition}`
                : ""}
              {apply_position.kafka_offset != null
                ? `@${apply_position.kafka_offset}`
                : ""}
            </DetailField>
            <DetailField label="Last apply">
              {apply_position.last_applied_at
                ? new Date(apply_position.last_applied_at).toLocaleString()
                : "—"}
            </DetailField>
          </>
        ) : null}
        {recent_stats.length > 0 ? (
          <DetailField label="Last slice">
            {recent_stats[0].events_total ?? 0} events · lag{" "}
            {fmtLag(recent_stats[0].kafka_consumer_lag)}
          </DetailField>
        ) : null}
      </dl>

      {recent_logs.length > 0 ? (
        <div className="space-y-2.5">
          <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
            Recent logs
          </p>
          <div className="space-y-2">
            {recent_logs.slice(0, 5).map((log, i) => (
              <div
                key={`${log.logged_at}-${i}`}
                className="rounded-xl border border-border/70 bg-surface px-3.5 py-2.5 text-[12px] leading-snug"
              >
                <span className="text-foreground-muted">
                  {new Date(log.logged_at).toLocaleTimeString()}
                </span>{" "}
                <Badge
                  tone={
                    log.level === "error"
                      ? "error"
                      : log.level === "warning"
                        ? "warning"
                        : "outline"
                  }
                >
                  {log.level}
                </Badge>{" "}
                <span className="text-foreground-secondary">{log.message}</span>
              </div>
            ))}
          </div>
        </div>
      ) : null}
    </div>
  );
}

export function CatalogTable() {
  const searchParams = useSearchParams();
  const [connections, setConnections] = useState<ConnectionOption[]>([]);
  const [q, setQ] = useState("");
  const [conn, setConn] = useState("");
  const [status, setStatus] = useState("");
  const [rag, setRag] = useState("");
  const [cdc, setCdc] = useState("");
  const [quarantined, setQuarantined] = useState("");
  const [needsFullLoad, setNeedsFullLoad] = useState("");
  const [page, setPage] = useState(1);
  const [expanded, setExpanded] = useState<number | null>(null);
  const [detail, setDetail] = useState<CatalogDetailResponse | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [replicationBusy, setReplicationBusy] = useState<number | null>(null);
  const [actionError, setActionError] = useState("");

  useEffect(() => {
    setRag(searchParams.get("rag") ?? "");
    setQuarantined(searchParams.get("quarantined") ?? "");
    setNeedsFullLoad(searchParams.get("needs_full_load") ?? "");
    setConn(searchParams.get("conn") ?? "");
    const catalogId = searchParams.get("catalog_id");
    if (catalogId) {
      const id = Number(catalogId);
      if (Number.isFinite(id)) {
        setExpanded(id);
        setDetailLoading(true);
        fetch(`/api/catalog/${id}`)
          .then((r) => (r.ok ? r.json() : null))
          .then((d) => setDetail(d))
          .finally(() => setDetailLoading(false));
      }
    }
  }, [searchParams]);

  const queryString = useMemo(
    () =>
      buildQuery(
        { q, conn, status, rag, cdc, quarantined, needsFullLoad },
        page,
      ),
    [q, conn, status, rag, cdc, quarantined, needsFullLoad, page],
  );

  const filterKey = `${q}|${conn}|${status}|${rag}|${cdc}|${quarantined}|${needsFullLoad}`;

  useEffect(() => {
    setPage(1);
  }, [filterKey]);

  const fetchCatalog = useCallback(
    () =>
      fetch(`/api/catalog?${queryString}`).then((r) => r.json()) as Promise<CatalogResponse>,
    [queryString],
  );

  const { data, refresh } = usePolling(fetchCatalog, 30_000);
  const { data: charts } = usePolling<CatalogChartsPayload>(
    () => fetch("/api/ops").then((r) => r.json()),
    60_000,
  );

  const items = data?.items ?? [];
  const total = data?.total ?? 0;

  const ragMix = [
    { name: "GREEN", value: charts?.kpis.applyGreen ?? 0 },
    { name: "AMBER", value: charts?.kpis.applyAmber ?? 0 },
    { name: "RED", value: charts?.kpis.applyRed ?? 0 },
  ].filter((r) => r.value > 0);

  const catalogStatus = charts?.catalogStatus ?? [];
  const engineMix = charts?.engineMix ?? [];

  useEffect(() => {
    fetch("/api/connections?limit=100&page=1")
      .then((r) => r.json())
      .then((d) => setConnections(d.items ?? []));
  }, []);

  useEffect(() => {
    setExpanded(null);
    setDetail(null);
  }, [queryString]);

  async function loadDetail(catalogId: number) {
    setDetailLoading(true);
    setDetail(null);
    try {
      const res = await fetch(`/api/catalog/${catalogId}`);
      if (res.ok) {
        setDetail((await res.json()) as CatalogDetailResponse);
      }
    } finally {
      setDetailLoading(false);
    }
  }

  async function setReplication(
    catalogId: number,
    mode:
      | "enable"
      | "disable"
      | "reset"
      | "unquarantine"
      | "scd2-enable"
      | "scd2-disable",
    reloadDetail = false,
  ) {
    setReplicationBusy(catalogId);
    setActionError("");
    try {
      const res = await fetch(`/api/catalog/${catalogId}`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ mode }),
      });
      const body = await res.json();
      if (!res.ok) {
        setActionError(body.error ?? "Failed to update catalog");
        return;
      }
      await refresh();
      if (reloadDetail && expanded === catalogId) {
        await loadDetail(catalogId);
      }
    } finally {
      setReplicationBusy(null);
    }
  }

  async function openDetail(catalogId: number) {
    setExpanded(catalogId);
    await loadDetail(catalogId);
  }

  function closeDetail() {
    setExpanded(null);
    setDetail(null);
  }

  useEffect(() => {
    if (expanded == null) return;
    function onKey(e: KeyboardEvent) {
      if (e.key === "Escape") {
        setExpanded(null);
        setDetail(null);
      }
    }
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [expanded]);

  const selectedRow = items.find((row) => row.catalog_id === expanded) ?? null;

  const selectClass = "input-field font-mono text-[12px]";

  return (
    <>
      <PageMeta
        label="Catalog"
        meta={
          <span className="text-[11px] text-foreground-muted">
            {total} table{total === 1 ? "" : "s"}
          </span>
        }
      />

      <div className="space-y-5">
        <div className="space-y-2.5">
          <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
            Inventory — what is in play
          </p>
          <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
            <StatCard
              compact
              label="Active CDC ready"
              value={String(charts?.kpis.cdcReady ?? 0)}
              deltaTone="success"
            />
            <StatCard
              compact
              label="Needs full load"
              value={String(charts?.kpis.needsFullLoad ?? 0)}
              deltaTone={(charts?.kpis.needsFullLoad ?? 0) > 0 ? "warning" : "success"}
            />
            <StatCard
              compact
              label="Quarantined"
              value={String(charts?.kpis.quarantinedTables ?? 0)}
              deltaTone={(charts?.kpis.quarantinedTables ?? 0) > 0 ? "error" : "success"}
            />
            <StatCard
              compact
              label="Connections"
              value={String(charts?.kpis.connections ?? 0)}
              deltaTone="neutral"
            />
          </div>
        </div>

        <div className="space-y-2.5">
          <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
            Mix — status, health, engines
          </p>
          <div className="grid gap-4 xl:grid-cols-3">
            <section className="panel">
              <div className="panel-header py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                  Catalog status
                </p>
              </div>
              <div className="panel-body h-52">
                {catalogStatus.length > 0 ? (
                  <ResponsiveContainer width="100%" height="100%">
                    <PieChart>
                      <Pie
                        data={catalogStatus}
                        dataKey="count"
                        nameKey="status"
                        innerRadius={40}
                        outerRadius={68}
                      >
                        {catalogStatus.map((row, i) => (
                          <Cell key={row.status} fill={statusFill(row.status, i)} />
                        ))}
                      </Pie>
                      <Tooltip {...chartTooltip} />
                      <Legend
                        verticalAlign="bottom"
                        height={28}
                        iconType="square"
                        iconSize={8}
                        wrapperStyle={{ fontSize: 11, paddingTop: 4 }}
                      />
                    </PieChart>
                  </ResponsiveContainer>
                ) : (
                  <p className="flex h-full items-center justify-center text-[12px] text-foreground-muted">
                    no catalog rows
                  </p>
                )}
              </div>
            </section>

            <section className="panel">
              <div className="panel-header py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                  RAG mix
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

            <section className="panel">
              <div className="panel-header py-2">
                <p className="text-[11px] font-medium uppercase tracking-wide text-foreground-muted">
                  Engine mix
                </p>
              </div>
              <div className="panel-body h-52">
                {engineMix.length > 0 ? (
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={engineMix}>
                      <XAxis dataKey="db_engine" tick={chartAxisTick} axisLine={false} tickLine={false} />
                      <YAxis tick={chartAxisTick} axisLine={false} tickLine={false} />
                      <Tooltip {...chartTooltip} />
                      <Bar dataKey="count" fill={CHART.accent} radius={[6, 6, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                ) : (
                  <p className="flex h-full items-center justify-center text-[12px] text-foreground-muted">
                    no engines
                  </p>
                )}
              </div>
            </section>
          </div>
        </div>

        <div className="space-y-2.5">
          <div className="flex items-end justify-between gap-3 px-0.5">
            <div>
              <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                Replicated tables
              </p>
              <p className="mt-1 text-[12px] text-foreground-secondary">
                Click a table to inspect health, lag, and replication controls.
              </p>
            </div>
          </div>

        <div className="panel overflow-hidden">
          <div className="catalog-filters">
            <input
              type="search"
              placeholder="Search tables…"
              value={q}
              onChange={(e) => setQ(e.target.value)}
              className="input-field w-full text-[13px]"
            />
            <select
              value={conn}
              onChange={(e) => setConn(e.target.value)}
              className={selectClass}
            >
              <option value="">All conn</option>
              {connections.map((c) => (
                <option key={c.alias} value={c.alias}>
                  {c.alias}
                </option>
              ))}
            </select>
            <select
              value={status}
              onChange={(e) => setStatus(e.target.value)}
              className={selectClass}
            >
              <option value="">All status</option>
              {STATUSES.map((s) => (
                <option key={s} value={s}>
                  {statusLabel(s)}
                </option>
              ))}
            </select>
            <select
              value={rag}
              onChange={(e) => setRag(e.target.value)}
              className={selectClass}
            >
              <option value="">All health</option>
              {RAGS.map((r) => (
                <option key={r} value={r}>
                  {healthWord(r)}
                </option>
              ))}
            </select>
            <select
              value={cdc}
              onChange={(e) => setCdc(e.target.value)}
              className={selectClass}
            >
              <option value="">CDC any</option>
              <option value="true">CDC on</option>
              <option value="false">CDC off</option>
            </select>
            <select
              value={quarantined}
              onChange={(e) => setQuarantined(e.target.value)}
              className={selectClass}
            >
              <option value="">Quarantine any</option>
              <option value="true">Quarantined</option>
              <option value="false">Ok</option>
            </select>
            <select
              value={needsFullLoad}
              onChange={(e) => setNeedsFullLoad(e.target.value)}
              className={selectClass}
            >
              <option value="">Full-load any</option>
              <option value="true">Needs load</option>
              <option value="false">Loaded</option>
            </select>
          </div>
        </div>

        {actionError ? (
          <div className="panel border-error/30 bg-error-subtle px-4 py-3 text-[12px] text-error">
            {actionError}
          </div>
        ) : null}

        {items.length === 0 ? (
          <div className="panel px-6 py-14 text-center">
            <p className="text-[13px] font-medium text-foreground">No catalog entries</p>
            <p className="mt-1 text-[12px] text-foreground-muted">
              Adjust filters or onboard tables from a connection.
            </p>
          </div>
        ) : (
          <div className="grid gap-3">
            {items.map((row) => {
              const replicating = row.active && row.cdc_enabled;
              return (
                <div
                  key={row.catalog_id}
                  role="button"
                  tabIndex={0}
                  className={`panel group cursor-pointer px-4 py-4 transition-[box-shadow,border-color,transform] duration-150 hover:-translate-y-px hover:border-accent/35 hover:shadow-md sm:px-5 ${
                    row.quarantined ? "border-error/35 bg-error-subtle/40" : ""
                  }`}
                  onClick={() => openDetail(row.catalog_id)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" || e.key === " ") {
                      e.preventDefault();
                      openDetail(row.catalog_id);
                    }
                  }}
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
                          <HealthLabel rag={row.health_rag} />
                        </div>
                        <p className="mt-1 truncate text-[12px] text-foreground-secondary">
                          <span className="font-mono text-[11px]">{row.conn_id}</span>
                          <span className="text-foreground-muted"> · </span>
                          {statusLabel(row.status)}
                          <span className="text-foreground-muted"> · </span>
                          {replicating ? "CDC on" : "CDC off"}
                          {row.kafka_lag != null ? (
                            <>
                              <span className="text-foreground-muted"> · </span>
                              lag {fmtLag(row.kafka_lag)}
                            </>
                          ) : null}
                        </p>
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-2">
                      {row.quarantined ? (
                        <span className="tag border-error/30 bg-error-subtle text-error">
                          Quarantined
                        </span>
                      ) : null}
                      {row.needs_full_load ? (
                        <span className="tag border-warning/30 bg-warning-subtle text-warning">
                          Needs load
                        </span>
                      ) : null}
                      {row.scd2_enabled ? (
                        <span className="tag border-accent/20 bg-accent-subtle text-accent">
                          History
                        </span>
                      ) : null}
                      <span className="text-[11px] text-foreground-muted group-hover:text-accent">
                        Open →
                      </span>
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        )}

        <div className="panel overflow-hidden">
          <Pagination
            page={page}
            total={total}
            pageSize={PAGE_SIZE}
            onPageChange={setPage}
          />
        </div>
        </div>
      </div>

      {expanded != null ? (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-foreground/40 p-4 backdrop-blur-[2px]"
          onClick={closeDetail}
        >
          <div
            role="dialog"
            aria-modal="true"
            aria-labelledby="catalog-detail-title"
            className="panel flex max-h-[85vh] w-full max-w-2xl flex-col overflow-hidden shadow-xl"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-start justify-between gap-3 border-b border-border px-5 py-4">
              <div>
                <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                  Catalog table
                </p>
                <h3
                  id="catalog-detail-title"
                  className="mt-1 text-[16px] font-semibold tracking-tight text-foreground"
                >
                  {selectedRow
                    ? `${selectedRow.source_schema}.${selectedRow.source_table}`
                    : detail?.catalog
                      ? `${detail.catalog.source_schema}.${detail.catalog.source_table}`
                      : "Table"}
                </h3>
                <p className="mt-1 text-[12px] text-foreground-muted">
                  {selectedRow?.conn_id ?? detail?.catalog.conn_id ?? ""}
                </p>
              </div>
              <button type="button" className="btn-secondary" onClick={closeDetail}>
                Close
              </button>
            </div>
            <div className="overflow-y-auto px-5 py-5">
              {detailLoading ? (
                <p className="py-6 text-center text-[12px] text-foreground-muted">Loading…</p>
              ) : detail ? (
                <CatalogDetailPanel
                  detail={detail}
                  busy={replicationBusy === expanded}
                  onEnable={() => setReplication(expanded, "enable", true)}
                  onDisable={() => setReplication(expanded, "disable", true)}
                  onReset={() => setReplication(expanded, "reset", true)}
                  onUnquarantine={() => setReplication(expanded, "unquarantine", true)}
                  onSetScd2={(enabled) =>
                    setReplication(
                      expanded,
                      enabled ? "scd2-enable" : "scd2-disable",
                      true,
                    )
                  }
                />
              ) : (
                <p className="py-6 text-center text-[12px] text-foreground-muted">
                  Detail unavailable
                </p>
              )}
            </div>
          </div>
        </div>
      ) : null}
    </>
  );
}
