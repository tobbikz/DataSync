/** Ops dashboard queries — live from base tables (MVs optional for heavy rollups). */

export const OPS_KPIS_SQL = `
  SELECT
    (SELECT COUNT(*)::int FROM cdc_catalog.connections WHERE active = true) AS connections,
    (SELECT COUNT(*)::int FROM cdc_catalog.catalog
       WHERE active = true AND cdc_enabled = true AND NOT needs_full_load) AS cdc_ready,
    (SELECT COUNT(*)::int FROM cdc_catalog.catalog
       WHERE active = true AND status = 'cdc_in_progress'::cdc_catalog.replication_status) AS cdc_in_progress,
    (SELECT COUNT(*)::int FROM cdc_catalog.catalog
       WHERE active = true AND needs_full_load) AS needs_full_load,
    (SELECT COUNT(*)::int FROM (
       SELECT DISTINCT ON (s.catalog_id) s.apply_health_rag
       FROM cdc_catalog.apply_batch_stats s
       WHERE s.logged_at >= now() - interval '3 days'
       ORDER BY s.catalog_id, s.logged_at DESC
     ) latest WHERE apply_health_rag = 'GREEN') AS apply_green,
    (SELECT COUNT(*)::int FROM (
       SELECT DISTINCT ON (s.catalog_id) s.apply_health_rag
       FROM cdc_catalog.apply_batch_stats s
       WHERE s.logged_at >= now() - interval '3 days'
       ORDER BY s.catalog_id, s.logged_at DESC
     ) latest WHERE apply_health_rag = 'AMBER') AS apply_amber,
    (SELECT COUNT(*)::int FROM (
       SELECT DISTINCT ON (s.catalog_id) s.apply_health_rag
       FROM cdc_catalog.apply_batch_stats s
       WHERE s.logged_at >= now() - interval '3 days'
       ORDER BY s.catalog_id, s.logged_at DESC
     ) latest WHERE apply_health_rag = 'RED') AS apply_red,
    (SELECT COUNT(*)::int FROM cdc_catalog.logs
       WHERE level = 'error' AND logged_at > now() - interval '24 hours') AS errors_24h,
    (SELECT COALESCE(SUM(lag), 0)::bigint FROM (
       SELECT DISTINCT ON (conn_id) kafka_consumer_lag AS lag
       FROM cdc_catalog.apply_batch_stats
       WHERE logged_at >= now() - interval '1 hour'
       ORDER BY conn_id, logged_at DESC
     ) t) AS total_kafka_lag,
    (SELECT COALESCE(SUM(dropped_unrecoverable), 0)::bigint FROM cdc_catalog.apply_batch_stats
       WHERE logged_at >= now() - interval '24 hours') AS dropped_unrecoverable_24h,
    (SELECT COALESCE(SUM(parse_skipped), 0)::bigint FROM cdc_catalog.apply_batch_stats
       WHERE logged_at >= now() - interval '24 hours') AS parse_skipped_24h,
    (SELECT COALESCE(SUM(dedup_skipped), 0)::bigint FROM cdc_catalog.apply_batch_stats
       WHERE logged_at >= now() - interval '24 hours') AS dedup_skipped_24h,
    (SELECT COUNT(*)::int FROM (
       SELECT DISTINCT ON (s.catalog_id) s.event_loss_status
       FROM cdc_catalog.apply_batch_stats s
       WHERE s.logged_at >= now() - interval '3 days'
       ORDER BY s.catalog_id, s.logged_at DESC
     ) latest WHERE event_loss_status <> 'ok') AS event_loss_tables,
    (SELECT COUNT(*)::int FROM cdc_catalog.capture_position
       WHERE status <> 'healthy'::cdc_catalog.cdc_health_status) AS capture_unhealthy,
    (SELECT COALESCE(MAX(capture_lag_seconds), 0)::bigint FROM cdc_catalog.capture_position) AS max_capture_lag,
    (SELECT COUNT(*)::int FROM cdc_catalog.catalog
       WHERE active = true AND status = 'quarantined'::cdc_catalog.replication_status) AS quarantined_tables,
    (SELECT COUNT(*)::int FROM cdc_catalog.apply_dlq
       WHERE status = 'parked') AS dlq_parked,
    (SELECT COALESCE(
       EXTRACT(EPOCH FROM (now() - MAX(logged_at)))::bigint, -1)
       FROM cdc_catalog.apply_batch_stats) AS seconds_since_last_slice
`;

export const OPS_EVENTS_HOURLY_SQL = `
  SELECT
    date_trunc('hour', s.logged_at) AS event_ts,
    s.conn_id,
    SUM(s.events_total)::bigint AS events_total,
    SUM(s.events_inserts)::bigint AS events_inserts,
    SUM(s.events_updates)::bigint AS events_updates,
    SUM(s.events_deletes)::bigint AS events_deletes
  FROM cdc_catalog.apply_batch_stats s
  WHERE s.logged_at >= now() - interval '3 days'
  GROUP BY 1, 2
  ORDER BY 1 ASC, 2 ASC
`;

export const OPS_CAPTURE_LAG_SQL = `
  SELECT
    cp.conn_id,
    cp.status::text AS capture_status,
    cp.capture_lag_seconds,
    CASE WHEN cp.status <> 'healthy'::cdc_catalog.cdc_health_status THEN 1 ELSE 0 END AS is_unhealthy,
    cp.binlog_file,
    cp.binlog_position,
    LEFT(cp.gtid_set, 120) AS gtid_set,
    cp.kafka_connect_name,
    cp.server_uuid,
    cp.last_event_ts,
    cp.last_error,
    cp.updated_at,
    cp.last_failed_source_schema,
    cp.last_failed_source_table
  FROM cdc_catalog.capture_position cp
  ORDER BY cp.capture_lag_seconds DESC NULLS LAST
`;

export const OPS_CATALOG_STATUS_SQL = `
  SELECT status::text AS status, COUNT(*)::int AS count
  FROM cdc_catalog.catalog
  WHERE active = true
  GROUP BY status
  ORDER BY count DESC
`;

export const OPS_ENGINE_MIX_SQL = `
  SELECT db_engine::text AS db_engine, COUNT(*)::int AS count
  FROM cdc_catalog.catalog
  WHERE active = true
  GROUP BY db_engine
  ORDER BY count DESC
`;

export const OPS_ERRORS_BY_COMPONENT_SQL = `
  SELECT component, COUNT(*)::int AS error_count
  FROM cdc_catalog.logs
  WHERE level = 'error' AND logged_at > now() - interval '24 hours'
  GROUP BY component
  ORDER BY error_count DESC
  LIMIT 12
`;

export const OPS_RECENT_ERRORS_SQL = `
  SELECT log_id, logged_at, level::text AS level, component, conn_id, message
  FROM cdc_catalog.logs
  WHERE level IN ('error', 'warning')
    AND logged_at > now() - interval '24 hours'
  ORDER BY logged_at DESC
  LIMIT 20
`;

export const OPS_APPLY_TAIL_SQL = `
  SELECT
    logged_at, conn_id, source_schema, source_table, batch_id,
    apply_health_rag, events_total, events_inserts, events_updates, events_deletes,
    events_seen_in_slice, events_per_minute, duration_ms,
    kafka_consumer_lag, kafka_partition_lag, capture_lag_seconds,
    apply_lag_seconds, seconds_since_last_apply,
    is_stale, is_inactive, is_quarantined, lag_scan_complete,
    slice_kind, reconcile_row_delta, apply_position_status,
    health_reason, event_loss_status
  FROM cdc_catalog.apply_batch_stats
  WHERE logged_at >= now() - interval '1 day'
  ORDER BY logged_at DESC
  LIMIT 40
`;

export const OPS_PIPELINE_TABLES_SQL = `
  SELECT
    c.conn_id,
    c.db_engine::text AS db_engine,
    c.source_schema,
    c.source_table,
    c.status::text AS status,
    c.cdc_enabled,
    c.needs_full_load,
    COALESCE(ev.events_24h, 0)::bigint AS events_24h,
    COALESCE(recent.events_5m, 0)::bigint AS events_5m,
    COALESCE(recent.events_inserts_5m, 0)::bigint AS events_inserts_5m,
    COALESCE(recent.events_updates_5m, 0)::bigint AS events_updates_5m,
    COALESCE(recent.events_deletes_5m, 0)::bigint AS events_deletes_5m,
    cp.status::text AS capture_status,
    cp.capture_lag_seconds,
    ap.apply_lag_seconds,
    ap.kafka_topic,
    ap.kafka_partition,
    COALESCE(lag.kafka_consumer_lag, 0)::bigint AS kafka_consumer_lag
  FROM cdc_catalog.catalog c
  LEFT JOIN cdc_catalog.capture_position cp ON cp.conn_id = c.conn_id
  LEFT JOIN cdc_catalog.apply_position ap ON ap.catalog_id = c.catalog_id
  LEFT JOIN LATERAL (
    SELECT SUM(s.events_total)::bigint AS events_24h
    FROM cdc_catalog.apply_batch_stats s
    WHERE s.catalog_id = c.catalog_id
      AND s.logged_at >= now() - interval '24 hours'
  ) ev ON true
  LEFT JOIN LATERAL (
    SELECT
      SUM(s.events_total)::bigint AS events_5m,
      SUM(s.events_inserts)::bigint AS events_inserts_5m,
      SUM(s.events_updates)::bigint AS events_updates_5m,
      SUM(s.events_deletes)::bigint AS events_deletes_5m
    FROM cdc_catalog.apply_batch_stats s
    WHERE s.catalog_id = c.catalog_id
      AND s.logged_at >= now() - interval '5 minutes'
  ) recent ON true
  LEFT JOIN LATERAL (
    SELECT s.kafka_consumer_lag
    FROM cdc_catalog.apply_batch_stats s
    WHERE s.catalog_id = c.catalog_id
    ORDER BY s.logged_at DESC
    LIMIT 1
  ) lag ON true
  WHERE c.active = true
  ORDER BY c.conn_id, c.source_schema, c.source_table
`;

export const REFRESH_OPS_VIEWS_SQL = `
  REFRESH MATERIALIZED VIEW CONCURRENTLY cdc_catalog.mv_tab_health_latest_3d;
  REFRESH MATERIALIZED VIEW CONCURRENTLY cdc_catalog.mv_tab_catalog;
  REFRESH MATERIALIZED VIEW CONCURRENTLY cdc_catalog.mv_tab_capture_latest;
  REFRESH MATERIALIZED VIEW CONCURRENTLY cdc_catalog.mv_tab_events_hourly_3d;
  REFRESH MATERIALIZED VIEW CONCURRENTLY cdc_catalog.mv_tab_kafka_hourly_3d;
  REFRESH MATERIALIZED VIEW CONCURRENTLY cdc_catalog.mv_tab_logs_hourly_3d;
`;

export const OPS_GAP_EVENTS_SQL = `
  SELECT
    gap_id,
    detected_at,
    conn_id,
    db_engine::text,
    gap_side,
    gap_kind,
    source_schema,
    source_table,
    detail,
    remediation,
    tables_flagged::int,
    resolved_at,
    batch_id
  FROM cdc_catalog.gap_events
  WHERE resolved_at IS NULL
  ORDER BY detected_at DESC
  LIMIT 25
`;

/** True hourly apply duration — matches Superset "Apply duration avg / hour". */
export const OPS_APPLY_DURATION_HOURLY_SQL = `
  SELECT
    date_trunc('hour', logged_at) AS event_ts,
    ROUND(AVG(duration_ms)::numeric, 1) AS avg_duration_ms,
    MAX(duration_ms)::bigint AS max_duration_ms
  FROM cdc_catalog.apply_batch_stats
  WHERE logged_at >= now() - interval '3 days'
  GROUP BY 1
  ORDER BY 1 ASC
`;

export const OPS_QUARANTINE_BY_CONN_SQL = `
  SELECT conn_id, COUNT(*)::int AS quarantined
  FROM cdc_catalog.catalog
  WHERE active = true
    AND status = 'quarantined'::cdc_catalog.replication_status
  GROUP BY conn_id
  ORDER BY quarantined DESC, conn_id
`;

export const OPS_EVENT_LOSS_MIX_SQL = `
  SELECT event_loss_status AS status, COUNT(*)::int AS count
  FROM (
    SELECT DISTINCT ON (catalog_id) event_loss_status
    FROM cdc_catalog.apply_batch_stats
    WHERE logged_at >= now() - interval '3 days'
    ORDER BY catalog_id, logged_at DESC
  ) latest
  GROUP BY event_loss_status
  ORDER BY count DESC
`;

export const OPS_TOP_LAG_TABLES_SQL = `
  SELECT
    conn_id,
    source_schema,
    source_table,
    kafka_consumer_lag::bigint AS kafka_consumer_lag,
    apply_health_rag
  FROM (
    SELECT DISTINCT ON (catalog_id)
      conn_id, source_schema, source_table, kafka_consumer_lag, apply_health_rag
    FROM cdc_catalog.apply_batch_stats
    WHERE logged_at >= now() - interval '3 days'
    ORDER BY catalog_id, logged_at DESC
  ) latest
  WHERE COALESCE(kafka_consumer_lag, 0) > 0
  ORDER BY kafka_consumer_lag DESC
  LIMIT 12
`;

export const OPS_DLQ_TAIL_SQL = `
  SELECT
    dlq_id,
    logged_at,
    conn_id,
    source_schema,
    source_table,
    op,
    reason,
    error_sqlstate,
    LEFT(error_message, 240) AS error_message,
    status,
    retry_count,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    gtid,
    batch_id,
    first_seen_at,
    resolved_at,
    resolved_by
  FROM cdc_catalog.apply_dlq
  WHERE status = 'parked'
  ORDER BY logged_at DESC
  LIMIT 40
`;

export const OPS_FULL_LOAD_CHECKPOINT_SQL = `
  SELECT
    fl.catalog_id,
    c.conn_id,
    c.source_schema,
    c.source_table,
    fl.worker_id,
    fl.batch_id,
    fl.phase,
    fl.rows_loaded,
    fl.source_rows,
    LEFT(fl.last_pk::text, 80) AS last_pk,
    LEFT(fl.slice_begin::text, 60) AS slice_begin,
    LEFT(fl.slice_end::text, 60) AS slice_end,
    fl.updated_at,
    CASE
      WHEN fl.source_rows IS NULL OR fl.source_rows = 0 THEN NULL
      ELSE ROUND((fl.rows_loaded::numeric / fl.source_rows::numeric) * 100, 1)
    END AS pct_complete
  FROM cdc_catalog.full_load_checkpoint fl
  JOIN cdc_catalog.catalog c ON c.catalog_id = fl.catalog_id
  ORDER BY fl.updated_at DESC
  LIMIT 50
`;

export const OPS_SLICE_QUALITY_SQL = `
  SELECT
    COUNT(*)::int AS slices_24h,
    COUNT(*) FILTER (WHERE is_stale)::int AS stale_slices,
    COUNT(*) FILTER (WHERE is_inactive)::int AS inactive_slices,
    COUNT(*) FILTER (WHERE NOT lag_scan_complete)::int AS lag_scan_incomplete,
    COALESCE(SUM(events_seen_in_slice), 0)::bigint AS events_seen,
    COALESCE(SUM(events_total), 0)::bigint AS events_applied,
    COALESCE(SUM(ABS(COALESCE(reconcile_row_delta, 0))), 0)::bigint AS reconcile_abs,
    COALESCE(
      AVG(events_per_minute) FILTER (
        WHERE events_per_minute > 0 AND events_total >= 10
      ),
      0
    )::bigint AS epm_avg,
    COUNT(DISTINCT slice_kind)::int AS slice_kinds
  FROM cdc_catalog.apply_batch_stats
  WHERE logged_at >= now() - interval '24 hours'
`;

export const OPS_ENGINE_CHECKPOINTS_SQL = `
  SELECT * FROM (
    SELECT
      'mongo'::text AS engine,
      conn_id,
      (database || '.' || collection) AS object_name,
      updated_at
    FROM cdc_catalog.cdc_mongo_resume
    UNION ALL
    SELECT
      'mssql'::text AS engine,
      conn_id,
      (database || '.' || schema_name || '.' || table_name) AS object_name,
      updated_at
    FROM cdc_catalog.cdc_mssql_lsn
  ) t
  ORDER BY updated_at DESC NULLS LAST
  LIMIT 40
`;

/** Hourly Kafka lag / apply lag from live apply_batch_stats (MV may be stale empty). */
export const OPS_KAFKA_HOURLY_SQL = `
  SELECT
    date_trunc('hour', logged_at) AS event_ts,
    conn_id,
    MAX(kafka_consumer_lag)::bigint AS kafka_consumer_lag_max,
    MAX(COALESCE(kafka_partition_lag, 0))::bigint AS kafka_partition_lag_max,
    -- Only real backlog: ignore idle wall-clock apply_lag when Kafka is caught up.
    COALESCE(
      ROUND(
        AVG(apply_lag_seconds) FILTER (
          WHERE COALESCE(kafka_consumer_lag, 0) > 0
             OR COALESCE(kafka_partition_lag, 0) > 0
        )
      )::int,
      0
    ) AS apply_lag_seconds_avg,
    ROUND(AVG(capture_lag_seconds))::int AS capture_lag_seconds_avg,
    SUM(events_total)::bigint AS events_total
  FROM cdc_catalog.apply_batch_stats
  WHERE logged_at >= now() - interval '3 days'
  GROUP BY 1, 2
  ORDER BY 1 ASC, 2 ASC
`;

export const OPS_APPLY_POSITIONS_SQL = `
  SELECT
    ap.conn_id,
    ap.source_schema,
    ap.source_table,
    ap.kafka_topic,
    ap.kafka_partition,
    ap.kafka_offset,
    ap.apply_lag_seconds,
    ap.status::text AS status,
    ap.last_applied_at,
    ap.last_error,
    CASE
      WHEN ap.last_applied_at IS NULL THEN NULL
      ELSE EXTRACT(EPOCH FROM (now() - ap.last_applied_at))::bigint
    END AS seconds_since_apply
  FROM cdc_catalog.apply_position ap
  ORDER BY ap.conn_id, ap.source_schema, ap.source_table
`;

export const OPS_EVENTS_THROUGHPUT_SQL = `
  SELECT
    date_trunc('hour', logged_at) AS event_ts,
    SUM(events_total)::bigint AS events_total,
    SUM(events_inserts)::bigint AS events_inserts,
    SUM(events_updates)::bigint AS events_updates,
    SUM(events_deletes)::bigint AS events_deletes,
    ROUND(
      AVG(events_per_minute) FILTER (
        WHERE events_per_minute > 0 AND events_total >= 10
      )
    )::bigint AS events_per_minute_avg,
    ROUND(AVG(duration_ms))::bigint AS duration_ms_avg,
    MAX(kafka_consumer_lag)::bigint AS kafka_consumer_lag_max,
    SUM(parse_skipped)::bigint AS parse_skipped,
    SUM(dedup_skipped)::bigint AS dedup_skipped,
    SUM(dropped_unrecoverable)::bigint AS dropped_unrecoverable
  FROM cdc_catalog.apply_batch_stats
  WHERE logged_at >= now() - interval '3 days'
  GROUP BY 1
  ORDER BY 1 ASC
`;
