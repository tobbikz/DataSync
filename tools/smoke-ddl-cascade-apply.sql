-- Local smoke: mixed-case columns, missing PK, and type cascade (no DataSync binary).
\set ON_ERROR_STOP on

DROP SCHEMA IF EXISTS lab_cascade CASCADE;
CREATE SCHEMA lab_cascade;
CREATE TABLE lab_cascade.qrtz_job_details (
  sched_name text,
  "JOB_DATA" bytea,
  _dl_load_timestamp timestamptz NOT NULL DEFAULT now(),
  _dl_load_date date,
  _dl_source_system varchar,
  _dl_snapshot_id text
);

-- CDC may emit job_data while the lake kept JOB_DATA. Staging LIKE lake must COPY
-- using the lake spelling, not a second case-variant column.
CREATE TEMP TABLE cdc_stg_lab_cascade_qrtz_job_details (
  LIKE lab_cascade.qrtz_job_details INCLUDING DEFAULTS
);
SELECT EXISTS (
  SELECT 1 FROM pg_attribute a
  JOIN pg_class c ON c.oid = a.attrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname LIKE 'pg_temp_%'
    AND c.relname = 'cdc_stg_lab_cascade_qrtz_job_details'
    AND a.attname = 'JOB_DATA'
    AND a.attnum > 0 AND NOT a.attisdropped
) AS staging_keeps_job_data;

-- Apply refuses COPY until the lake PK exists (source key + _dl_load_timestamp).
ALTER TABLE lab_cascade.qrtz_job_details
  ADD PRIMARY KEY (sched_name, _dl_load_timestamp);
SELECT EXISTS (
  SELECT 1
  FROM pg_index i
  JOIN pg_class c ON c.oid = i.indrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'lab_cascade'
    AND c.relname = 'qrtz_job_details'
    AND i.indisprimary
) AS lake_pk_present;

-- Type cascade: bigint -> text must succeed in place so apply can take text payloads.
ALTER TABLE lab_cascade.qrtz_job_details ADD COLUMN "bookId" bigint;
INSERT INTO lab_cascade.qrtz_job_details (sched_name, "bookId") VALUES ('s1', 42);
ALTER TABLE lab_cascade.qrtz_job_details
  ALTER COLUMN "bookId" TYPE text USING "bookId"::text;
SELECT data_type = 'text' AS bookid_is_text
FROM information_schema.columns
WHERE table_schema = 'lab_cascade'
  AND table_name = 'qrtz_job_details'
  AND column_name = 'bookId';

SELECT 'ddl_cascade_apply_smoke_ok' AS status;
