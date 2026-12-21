-- Local smoke: prove TEMP staging drift + DROP/recreate fix (no DataSync binary needed).
\set ON_ERROR_STOP on

DROP SCHEMA IF EXISTS lab_src CASCADE;
CREATE SCHEMA lab_src;
CREATE TABLE lab_src.demo_events (
  id bigint PRIMARY KEY,
  agent text,
  _dl_load_timestamp timestamptz,
  _dl_load_date date,
  _dl_source_system varchar,
  _dl_snapshot_id text
);

CREATE TEMP TABLE cdc_stg_lab_src_demo_events (LIKE lab_src.demo_events INCLUDING DEFAULTS);

ALTER TABLE lab_src.demo_events ADD COLUMN agent_account text NULL;
TRUNCATE cdc_stg_lab_src_demo_events;

-- Same probe as cpp temp_staging_matches_lake_columns()
SELECT
  (SELECT count(*)::int
     FROM pg_attribute a
     JOIN pg_class c ON c.oid = a.attrelid
     JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relname = 'cdc_stg_lab_src_demo_events'
      AND n.nspname LIKE 'pg_temp_%'
      AND a.attnum > 0 AND NOT a.attisdropped
      AND a.attname <> '_cdc_stg_kafka_offset') AS stg_cols,
  (SELECT count(*)::int
     FROM information_schema.columns
    WHERE table_schema = 'lab_src' AND table_name = 'demo_events') AS lake_cols;

-- Stale TEMP must not have agent_account
SELECT NOT EXISTS (
  SELECT 1
  FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relname = 'cdc_stg_lab_src_demo_events'
    AND n.nspname LIKE 'pg_temp_%'
    AND a.attname = 'agent_account'
    AND a.attnum > 0 AND NOT a.attisdropped
) AS stale_missing_agent_account;

-- NEW fix path: DROP + recreate LIKE (what ensure_temp_table_like does on mismatch)
DROP TABLE IF EXISTS cdc_stg_lab_src_demo_events;
CREATE TEMP TABLE cdc_stg_lab_src_demo_events (LIKE lab_src.demo_events INCLUDING DEFAULTS);

SELECT
  (SELECT count(*)::int
     FROM pg_attribute a
     JOIN pg_class c ON c.oid = a.attrelid
     JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relname = 'cdc_stg_lab_src_demo_events'
      AND n.nspname LIKE 'pg_temp_%'
      AND a.attnum > 0 AND NOT a.attisdropped
      AND a.attname <> '_cdc_stg_kafka_offset') AS stg_cols_after_fix,
  (SELECT count(*)::int
     FROM information_schema.columns
    WHERE table_schema = 'lab_src' AND table_name = 'demo_events') AS lake_cols_after_fix;

COPY cdc_stg_lab_src_demo_events
  (id, agent, agent_account, _dl_load_timestamp, _dl_load_date, _dl_source_system, _dl_snapshot_id)
FROM STDIN WITH (FORMAT csv);
1,bob,acc1,2026-10-28 12:00:00+00,2026-10-28,MariaDB,batch1
\.

SELECT id, agent, agent_account FROM cdc_stg_lab_src_demo_events;

-- After a batch the apply session must drop TEMP heaps (DISCARD TEMP).
DISCARD TEMP;
SELECT NOT EXISTS (
  SELECT 1
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname LIKE 'pg_temp_%'
    AND c.relname LIKE 'cdc_stg_%'
    AND c.relkind = 'r'
) AS temps_discarded;

SELECT 'temp_staging_drift_smoke_ok' AS status;
