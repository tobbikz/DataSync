"use client";

import { usePolling } from "@/lib/use-polling";

interface ConnectionRow {
  alias: string;
  db_engine: string;
  host: string;
  port: number;
  db_name: string;
  username: string;
  active: boolean;
  created_at?: string;
  updated_at?: string;
}

function engineLabel(engine: string) {
  if (engine === "mariadb") return "MariaDB";
  if (engine === "mssql") return "SQL Server";
  if (engine === "mongodb") return "MongoDB";
  if (engine === "postgres" || engine === "postgresql") return "PostgreSQL";
  return engine;
}

function Field({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-xl bg-surface-muted/70 px-3.5 py-3">
      <dt className="text-[10px] font-semibold uppercase tracking-wide text-foreground-muted">
        {label}
      </dt>
      <dd className="mt-1 break-all font-mono text-[12px] font-medium text-foreground">
        {value}
      </dd>
    </div>
  );
}

export function ConnectionDetailPanel({ alias }: { alias: string }) {
  const { data, loading } = usePolling<ConnectionRow>(
    () =>
      fetch(`/api/connections/${encodeURIComponent(alias)}/detail`).then(async (r) => {
        if (!r.ok) throw new Error("detail fetch failed");
        const body = await r.json();
        return body.connection as ConnectionRow;
      }),
    30_000,
  );

  if (loading && !data) {
    return <p className="py-6 text-center text-[12px] text-foreground-muted">Loading…</p>;
  }

  if (!data) {
    return <p className="py-6 text-center text-[12px] text-error">Could not load connection</p>;
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-2">
        <span className="tag border-accent/20 bg-accent-subtle text-accent">
          {engineLabel(data.db_engine)}
        </span>
        <span
          className={`inline-flex items-center gap-1.5 text-[11px] font-medium ${
            data.active ? "text-success" : "text-foreground-muted"
          }`}
        >
          <span className={`status-dot ${data.active ? "status-dot--ok" : "status-dot--idle"}`} />
          {data.active ? "Active" : "Inactive"}
        </span>
      </div>

      <dl className="grid gap-2.5 sm:grid-cols-2">
        <Field label="Name" value={data.alias} />
        <Field label="Engine" value={engineLabel(data.db_engine)} />
        <Field label="Host" value={data.host} />
        <Field label="Port" value={String(data.port)} />
        <Field label="Database" value={data.db_name || "—"} />
        <Field label="Username" value={data.username || "—"} />
        {data.created_at ? (
          <Field label="Created" value={new Date(data.created_at).toLocaleString()} />
        ) : null}
        {data.updated_at ? (
          <Field label="Updated" value={new Date(data.updated_at).toLocaleString()} />
        ) : null}
      </dl>
    </div>
  );
}
