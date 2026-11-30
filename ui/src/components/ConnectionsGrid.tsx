"use client";

import { useCallback, useEffect, useState } from "react";
import { AddConnectionWizard } from "./AddConnectionWizard";
import { ConnectionDetailPanel } from "./ConnectionDetailPanel";
import { ConnectionsCharts } from "./ConnectionsCharts";
import { PageMeta, PanelSkeleton } from "./DashboardShell";
import { Pagination } from "./Pagination";
import { PAGE_SIZE } from "@/lib/pagination";

interface Connection {
  alias: string;
  db_engine: string;
  host: string;
  port: number;
  db_name: string;
  username: string;
  active: boolean;
}

function engineLabel(engine: string) {
  if (engine === "mariadb") return "MariaDB";
  if (engine === "mssql") return "SQL Server";
  if (engine === "mongodb") return "MongoDB";
  if (engine === "postgres" || engine === "postgresql") return "PostgreSQL";
  return engine;
}

function engineMark(engine: string) {
  if (engine === "mariadb") return "M";
  if (engine === "mssql") return "S";
  if (engine === "mongodb") return "G";
  if (engine === "postgres" || engine === "postgresql") return "P";
  return (engine?.[0] ?? "?").toUpperCase();
}

export function ConnectionsGrid() {
  const [items, setItems] = useState<Connection[]>([]);
  const [loading, setLoading] = useState(true);
  const [page, setPage] = useState(1);
  const [total, setTotal] = useState(0);
  const [wizardOpen, setWizardOpen] = useState(false);
  const [editAlias, setEditAlias] = useState<string | null>(null);
  const [deleteAlias, setDeleteAlias] = useState<string | null>(null);
  const [editConfirmAlias, setEditConfirmAlias] = useState<string | null>(null);
  const [selectedAlias, setSelectedAlias] = useState<string | null>(null);
  const [busyAlias, setBusyAlias] = useState<string | null>(null);
  const [actionError, setActionError] = useState("");

  const refresh = useCallback(() => {
    setLoading(true);
    return fetch(`/api/connections?page=${page}&limit=${PAGE_SIZE}`)
      .then((r) => r.json())
      .then((d) => {
        setItems(d.items ?? []);
        setTotal(d.total ?? 0);
      })
      .finally(() => setLoading(false));
  }, [page]);

  useEffect(() => {
    refresh();
  }, [refresh]);

  useEffect(() => {
    if (!selectedAlias) return;
    function onKey(e: KeyboardEvent) {
      if (e.key === "Escape") setSelectedAlias(null);
    }
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [selectedAlias]);

  const firstTime = !loading && total === 0;
  const showWizard = wizardOpen || firstTime || !!editAlias;

  function handleSaved() {
    setEditAlias(null);
    setWizardOpen(false);
    if (page === 1) {
      refresh();
    } else {
      setPage(1);
    }
  }

  function openEdit(alias: string) {
    setEditConfirmAlias(null);
    setEditAlias(alias);
    setWizardOpen(false);
    setActionError("");
  }

  async function confirmDelete() {
    if (!deleteAlias) return;
    setBusyAlias(deleteAlias);
    setActionError("");
    try {
      const res = await fetch(
        `/api/connections/${encodeURIComponent(deleteAlias)}`,
        { method: "DELETE" },
      );
      const data = await res.json();
      if (!res.ok) {
        setActionError(data.error ?? "Failed to delete connection");
        return;
      }
      setDeleteAlias(null);
      await refresh();
    } finally {
      setBusyAlias(null);
    }
  }

  return (
    <>
      <PageMeta
        label="Connections"
        meta={
          !loading && !firstTime ? (
            <span className="text-[11px] text-foreground-muted">
              {total} source{total === 1 ? "" : "s"}
            </span>
          ) : null
        }
        actions={
          !loading && !firstTime ? (
            <button
              type="button"
              onClick={() => {
                setEditAlias(null);
                setWizardOpen(true);
              }}
              className="btn-primary"
            >
              Add connection
            </button>
          ) : null
        }
      />

      {actionError ? (
        <div className="panel border-error/30 bg-error-subtle px-4 py-3 text-[12px] text-error">
          {actionError}
        </div>
      ) : null}

      {loading ? (
        <PanelSkeleton rows={5} />
      ) : (
        <div className="relative flex min-h-0 flex-1 flex-col">
          <AddConnectionWizard
            open={showWizard}
            firstTime={firstTime && !editAlias}
            editAlias={editAlias}
            onClose={() => {
              setWizardOpen(false);
              setEditAlias(null);
            }}
            onCreated={handleSaved}
          />

          {!firstTime ? (
            <div className="space-y-4">
              <div className="flex items-end justify-between gap-3 px-0.5">
                <div>
                  <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                    Registered sources
                  </p>
                  <p className="mt-1 text-[12px] text-foreground-secondary">
                    Click a source to inspect connection settings.
                  </p>
                </div>
              </div>

              {items.length === 0 ? (
                <div className="panel px-6 py-14 text-center">
                  <p className="text-[13px] font-medium text-foreground">No connections on this page</p>
                  <p className="mt-1 text-[12px] text-foreground-muted">Try another page or add a source.</p>
                </div>
              ) : (
                <div className="grid gap-3">
                  {items.map((c) => {
                    const busy = busyAlias === c.alias;
                    return (
                      <div
                        key={c.alias}
                        role="button"
                        tabIndex={0}
                        className="panel group cursor-pointer px-4 py-4 transition-[box-shadow,border-color,transform] duration-150 hover:-translate-y-px hover:border-accent/35 hover:shadow-md sm:px-5"
                        onClick={() => setSelectedAlias(c.alias)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter" || e.key === " ") {
                            e.preventDefault();
                            setSelectedAlias(c.alias);
                          }
                        }}
                      >
                        <div className="flex flex-wrap items-center justify-between gap-4">
                          <div className="flex min-w-0 items-center gap-3.5">
                            <div className="flex size-11 shrink-0 items-center justify-center rounded-xl bg-accent-subtle text-[13px] font-bold text-accent">
                              {engineMark(c.db_engine)}
                            </div>
                            <div className="min-w-0">
                              <div className="flex flex-wrap items-center gap-2">
                                <p className="truncate text-[14px] font-semibold tracking-tight text-foreground">
                                  {c.alias}
                                </p>
                                <span
                                  className={`inline-flex items-center gap-1.5 text-[11px] font-medium ${
                                    c.active ? "text-success" : "text-foreground-muted"
                                  }`}
                                >
                                  <span
                                    className={`status-dot ${c.active ? "status-dot--ok" : "status-dot--idle"}`}
                                  />
                                  {c.active ? "Active" : "Off"}
                                </span>
                              </div>
                              <p className="mt-1 truncate text-[12px] text-foreground-secondary">
                                {engineLabel(c.db_engine)}
                                <span className="text-foreground-muted"> · </span>
                                <span className="font-mono text-[11px]">
                                  {c.host}:{c.port}
                                </span>
                                {c.db_name ? (
                                  <>
                                    <span className="text-foreground-muted"> · </span>
                                    <span className="font-mono text-[11px]">{c.db_name}</span>
                                  </>
                                ) : null}
                              </p>
                            </div>
                          </div>

                          <div
                            className="flex items-center gap-2"
                            onClick={(e) => e.stopPropagation()}
                          >
                            <button
                              type="button"
                              className="btn-secondary"
                              disabled={busy}
                              onClick={() => {
                                setEditConfirmAlias(c.alias);
                                setActionError("");
                              }}
                            >
                              Edit
                            </button>
                            <button
                              type="button"
                              className="btn-danger"
                              disabled={busy}
                              onClick={() => {
                                setDeleteAlias(c.alias);
                                setActionError("");
                              }}
                            >
                              Delete
                            </button>
                          </div>
                        </div>
                      </div>
                    );
                  })}

                  <div className="rounded-xl border border-border/70 bg-surface/80 px-2">
                    <Pagination
                      page={page}
                      total={total}
                      pageSize={PAGE_SIZE}
                      onPageChange={setPage}
                    />
                  </div>
                </div>
              )}

              <ConnectionsCharts aliases={items.map((c) => c.alias)} />
            </div>
          ) : null}
        </div>
      )}

      {selectedAlias ? (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-foreground/40 p-4 backdrop-blur-[2px]"
          onClick={() => setSelectedAlias(null)}
        >
          <div
            role="dialog"
            aria-modal="true"
            aria-labelledby="connection-detail-title"
            className="panel w-full max-w-lg overflow-hidden shadow-xl"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-start justify-between gap-3 border-b border-border px-5 py-4">
              <div>
                <p className="text-[10px] font-semibold uppercase tracking-[0.08em] text-foreground-muted">
                  Connection
                </p>
                <h3
                  id="connection-detail-title"
                  className="mt-1 text-[16px] font-semibold tracking-tight text-foreground"
                >
                  {selectedAlias}
                </h3>
              </div>
              <button
                type="button"
                className="btn-secondary"
                onClick={() => setSelectedAlias(null)}
              >
                Close
              </button>
            </div>
            <div className="px-5 py-5">
              <ConnectionDetailPanel alias={selectedAlias} />
            </div>
          </div>
        </div>
      ) : null}

      {editConfirmAlias ? (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-foreground/40 p-4 backdrop-blur-[2px]">
          <div className="panel w-full max-w-md p-5 shadow-xl">
            <h3 className="text-[15px] font-semibold tracking-tight text-foreground">
              Edit connection
            </h3>
            <p className="mt-2 text-[13px] leading-relaxed text-foreground-secondary">
              Edit settings for <span className="font-mono font-medium text-foreground">{editConfirmAlias}</span>?
            </p>
            <div className="mt-5 flex justify-end gap-2">
              <button
                type="button"
                className="btn-secondary"
                onClick={() => setEditConfirmAlias(null)}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn-primary"
                onClick={() => openEdit(editConfirmAlias)}
              >
                Continue
              </button>
            </div>
          </div>
        </div>
      ) : null}

      {deleteAlias ? (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-foreground/40 p-4 backdrop-blur-[2px]">
          <div className="panel w-full max-w-md p-5 shadow-xl">
            <h3 className="text-[15px] font-semibold tracking-tight text-foreground">
              Delete connection
            </h3>
            <p className="mt-2 text-[13px] leading-relaxed text-foreground-secondary">
              Remove <span className="font-mono font-medium text-foreground">{deleteAlias}</span>? This cannot be
              undone. Catalog tables for this source must be removed first.
            </p>
            <div className="mt-5 flex justify-end gap-2">
              <button
                type="button"
                className="btn-secondary"
                onClick={() => setDeleteAlias(null)}
                disabled={busyAlias === deleteAlias}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn-danger"
                onClick={confirmDelete}
                disabled={busyAlias === deleteAlias}
              >
                {busyAlias === deleteAlias ? "Deleting…" : "Delete"}
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </>
  );
}
