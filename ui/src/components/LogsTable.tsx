"use client";

import { Suspense, useCallback, useEffect, useRef, useState } from "react";
import { useSearchParams } from "next/navigation";
import { PageMeta } from "./DashboardShell";
import { Pagination } from "./Pagination";
import { StatCard } from "./StatCard";
import { usePolling } from "@/lib/use-polling";
import { PAGE_SIZE } from "@/lib/pagination";

interface LogRow {
  log_id: number;
  logged_at: string;
  level: string;
  component: string;
  message: string;
  conn_id: string | null;
  batch_id?: string | null;
  source_schema?: string | null;
  source_table?: string | null;
}

interface LogsResponse {
  items: LogRow[];
  total: number;
  page: number;
  limit: number;
  summary?: {
    info: number;
    warning: number;
    error: number;
    debug: number;
  };
}

const LEVEL_FILTERS = [
  { id: "", label: "All" },
  { id: "info", label: "Info" },
  { id: "warning", label: "Warning" },
  { id: "error", label: "Error" },
] as const;

function levelDotClass(level: string) {
  if (level === "error") return "status-dot--error";
  if (level === "warning") return "status-dot--warn";
  if (level === "info") return "status-dot--ok";
  return "status-dot--idle";
}

function levelTone(level: string): "success" | "warning" | "error" | "neutral" {
  if (level === "error") return "error";
  if (level === "warning") return "warning";
  if (level === "info") return "success";
  return "neutral";
}

function formatTime(iso: string) {
  return new Date(iso).toLocaleTimeString(undefined, {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function formatDay(iso: string) {
  return new Date(iso).toLocaleDateString(undefined, {
    month: "short",
    day: "numeric",
  });
}

function formatSource(log: LogRow) {
  return log.conn_id ? `${log.component} · ${log.conn_id}` : log.component;
}

function truncate(text: string, max = 140) {
  if (text.length <= max) return text;
  return `${text.slice(0, max)}…`;
}

function LogsTableInner() {
  const searchParams = useSearchParams();
  const highlightId = searchParams.get("log_id");
  const [level, setLevel] = useState("");
  const [page, setPage] = useState(1);
  const [expanded, setExpanded] = useState<string | null>(null);
  const highlightRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    setPage(1);
    setExpanded(null);
  }, [level]);

  const fetchLogs = useCallback(() => {
    const params = new URLSearchParams({
      page: String(page),
      limit: String(PAGE_SIZE),
    });
    if (level) params.set("level", level);
    if (highlightId) params.set("log_id", highlightId);
    return fetch(`/api/logs?${params}`).then((r) => r.json()) as Promise<LogsResponse>;
  }, [level, page, highlightId]);

  const { data, refresh } = usePolling(fetchLogs, 10_000);

  const items = data?.items ?? [];
  const total = data?.total ?? 0;
  const summary = data?.summary ?? { info: 0, warning: 0, error: 0, debug: 0 };

  useEffect(() => {
    refresh();
  }, [level, page, highlightId, refresh]);

  useEffect(() => {
    if (!highlightId || items.length === 0) return;
    const match = items.find((log) => String(log.log_id) === highlightId);
    if (match) {
      setExpanded(String(match.log_id));
      requestAnimationFrame(() => {
        highlightRef.current?.scrollIntoView({ behavior: "smooth", block: "center" });
      });
    }
  }, [highlightId, items]);

  function rowKey(log: LogRow) {
    return String(log.log_id);
  }

  function toggleRow(key: string) {
    setExpanded((prev) => (prev === key ? null : key));
  }

  return (
    <>
      <PageMeta
        label="Logs"
        meta={
          <span className="text-[11px] text-foreground-muted">
            {total.toLocaleString()} event{total === 1 ? "" : "s"}
          </span>
        }
      />

      <div className="space-y-5">
        <div className="space-y-2.5">
          <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
            Pulse — last 24 hours
          </p>
          <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
            <StatCard
              compact
              label="Errors"
              value={String(summary.error)}
              deltaTone={summary.error > 0 ? "error" : "success"}
            />
            <StatCard
              compact
              label="Warnings"
              value={String(summary.warning)}
              deltaTone={summary.warning > 0 ? "warning" : "success"}
            />
            <StatCard compact label="Info" value={String(summary.info)} deltaTone="neutral" />
            <StatCard compact label="Debug" value={String(summary.debug)} deltaTone="neutral" />
          </div>
        </div>

        <div className="space-y-4">
          <div className="flex flex-wrap items-end justify-between gap-3 px-0.5">
            <div>
              <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                Stream — control plane events
              </p>
              <p className="mt-1 text-[12px] text-foreground-secondary">
                Click a row to expand conn and message.
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-1.5">
              {LEVEL_FILTERS.map((f) => (
                <button
                  key={f.id || "all"}
                  type="button"
                  onClick={() => setLevel(f.id)}
                  className={
                    level === f.id
                      ? "btn-primary py-1 text-[10px]"
                      : "btn-secondary py-1 text-[10px]"
                  }
                >
                  {f.label}
                </button>
              ))}
            </div>
          </div>

          {items.length === 0 ? (
            <div className="panel px-6 py-14 text-center">
              <p className="text-[13px] font-medium text-foreground">No log entries</p>
              <p className="mt-1 text-[12px] text-foreground-muted">
                Try another level filter or wait for the next daemon cycle.
              </p>
            </div>
          ) : (
            <div className="grid gap-3">
              {items.map((log) => {
                const key = rowKey(log);
                const isOpen = expanded === key;
                const isHighlighted = highlightId === key;
                const table =
                  log.source_schema && log.source_table
                    ? `${log.source_schema}.${log.source_table}`
                    : null;

                return (
                  <div
                    key={key}
                    ref={isHighlighted ? highlightRef : undefined}
                    role="button"
                    tabIndex={0}
                    className={`panel group cursor-pointer px-4 py-4 transition-[box-shadow,border-color,transform] duration-150 hover:-translate-y-px hover:border-accent/35 hover:shadow-md sm:px-5 ${
                      isOpen ? "border-accent/40 shadow-md" : ""
                    } ${isHighlighted ? "border-accent/50 bg-accent-subtle/25" : ""} ${
                      !isOpen && log.level === "error"
                        ? "border-error/25 bg-error-subtle/30"
                        : !isOpen && log.level === "warning"
                          ? "border-warning/25 bg-warning-subtle/25"
                          : ""
                    }`}
                    onClick={() => toggleRow(key)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        toggleRow(key);
                      }
                    }}
                  >
                    <div className="flex flex-wrap items-start justify-between gap-3">
                      <div className="flex min-w-0 flex-1 items-start gap-3.5">
                        <div className="mt-0.5 flex size-11 shrink-0 items-center justify-center rounded-xl bg-surface-muted">
                          <span className={`status-dot ${levelDotClass(log.level)}`} aria-hidden />
                        </div>
                        <div className="min-w-0 flex-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <span
                              className={`inline-flex items-center gap-1.5 text-[11px] font-semibold uppercase tracking-wide ${
                                levelTone(log.level) === "error"
                                  ? "text-error"
                                  : levelTone(log.level) === "warning"
                                    ? "text-warning"
                                    : "text-foreground-muted"
                              }`}
                            >
                              {log.level}
                            </span>
                            <span className="text-[11px] text-foreground-muted">·</span>
                            <p className="truncate font-mono text-[12px] text-foreground-secondary">
                              {formatSource(log)}
                            </p>
                          </div>
                          <p className="mt-1.5 text-[13px] leading-snug text-foreground">
                            {isOpen ? log.message : truncate(log.message)}
                          </p>
                          {table ? (
                            <p className="mt-1 font-mono text-[11px] text-foreground-muted">
                              {table}
                            </p>
                          ) : null}
                        </div>
                      </div>

                      <div className="flex shrink-0 flex-col items-end gap-1 text-right">
                        <time className="font-mono text-[12px] tabular-nums text-foreground-secondary">
                          {formatTime(log.logged_at)}
                        </time>
                        <span className="text-[11px] text-foreground-muted">
                          {formatDay(log.logged_at)}
                        </span>
                        <span className="text-[11px] text-foreground-muted group-hover:text-accent">
                          {isOpen ? "Collapse" : "Expand →"}
                        </span>
                      </div>
                    </div>

                    {isOpen ? (
                      <div
                        className="mt-4 border-t border-border/70 pt-4"
                        onClick={(e) => e.stopPropagation()}
                      >
                        <div className="space-y-2.5 rounded-xl bg-surface-muted/70 px-3.5 py-3">
                          {log.conn_id ? (
                            <div>
                              <p className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
                                Conn
                              </p>
                              <p className="mt-1 font-mono text-[12px] font-medium text-foreground">
                                {log.conn_id}
                              </p>
                            </div>
                          ) : null}
                          <div>
                            <p className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
                              Message
                            </p>
                            <p className="mt-1.5 whitespace-pre-wrap font-mono text-[12px] leading-relaxed text-foreground">
                              {log.message}
                            </p>
                          </div>
                        </div>
                      </div>
                    ) : null}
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
    </>
  );
}

export function LogsTable() {
  return (
    <Suspense
      fallback={
        <div className="space-y-3">
          <div className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">
            {[1, 2, 3, 4].map((i) => (
              <div key={i} className="panel h-[72px] animate-pulse bg-surface-muted" />
            ))}
          </div>
        </div>
      }
    >
      <LogsTableInner />
    </Suspense>
  );
}
