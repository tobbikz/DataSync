-- Manual swap of cdc_catalog.apply_dedup to daily RANGE partitions.
-- Run with DataSync stopped. Do not run from the daemon.
-- Catalog DB only (datasync). Never against the lake.
--
-- Step 1 is one transaction: rename the live heap, create the partitioned
-- parent, DEFAULT partition, and daily partitions from yesterday through
-- today+3 (UTC). Step 2 copies the last 8 hours using applied_at (indexed
-- on the old table). Step 3 ANALYZEs the new parent.
--
-- DROP TABLE apply_dedup_old is left commented until apply is verified.

BEGIN;

ALTER TABLE cdc_catalog.apply_dedup RENAME TO apply_dedup_old;

-- Index / constraint names are schema-unique; free the live names for the new table.
ALTER INDEX IF EXISTS cdc_catalog.apply_dedup_pkey RENAME TO apply_dedup_old_pkey;
ALTER INDEX IF EXISTS cdc_catalog.apply_dedup_applied_idx RENAME TO apply_dedup_old_applied_idx;
DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'apply_dedup_catalog_id_fkey'
      AND conrelid = 'cdc_catalog.apply_dedup_old'::regclass
  ) THEN
    ALTER TABLE cdc_catalog.apply_dedup_old
      RENAME CONSTRAINT apply_dedup_catalog_id_fkey TO apply_dedup_old_catalog_id_fkey;
  END IF;
END $$;

CREATE TABLE cdc_catalog.apply_dedup (
  catalog_id bigint NOT NULL,
  event_id text NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now(),
  batch_id text,
  PRIMARY KEY (catalog_id, event_id, applied_at)
) PARTITION BY RANGE (applied_at);

CREATE TABLE cdc_catalog.apply_dedup_default
  PARTITION OF cdc_catalog.apply_dedup DEFAULT;

DO $$
DECLARE
  d date;
  start_d date := ((now() AT TIME ZONE 'UTC')::date - 1);
  end_d date := ((now() AT TIME ZONE 'UTC')::date + 3);
  part text;
  from_ts text;
  to_ts text;
BEGIN
  d := start_d;
  WHILE d <= end_d LOOP
    part := 'apply_dedup_p' || to_char(d, 'YYYYMMDD');
    from_ts := to_char(d, 'YYYY-MM-DD') || ' 00:00:00+00';
    to_ts := to_char((d + 1), 'YYYY-MM-DD') || ' 00:00:00+00';
    EXECUTE format(
      'CREATE TABLE cdc_catalog.%I PARTITION OF cdc_catalog.apply_dedup FOR VALUES FROM (%L) TO (%L)',
      part,
      from_ts,
      to_ts);
    d := d + 1;
  END LOOP;
END $$;

COMMIT;

INSERT INTO cdc_catalog.apply_dedup (catalog_id, event_id, applied_at, batch_id)
SELECT catalog_id, event_id, applied_at, batch_id
FROM cdc_catalog.apply_dedup_old
WHERE applied_at >= (now() - interval '8 hours');

ANALYZE cdc_catalog.apply_dedup;

-- Rollback (DataSync still stopped; new table unused or apply broken):
-- BEGIN;
-- DROP TABLE IF EXISTS cdc_catalog.apply_dedup;
-- ALTER TABLE cdc_catalog.apply_dedup_old RENAME TO apply_dedup;
-- ALTER INDEX IF EXISTS cdc_catalog.apply_dedup_old_pkey RENAME TO apply_dedup_pkey;
-- ALTER INDEX IF EXISTS cdc_catalog.apply_dedup_old_applied_idx RENAME TO apply_dedup_applied_idx;
-- ALTER TABLE cdc_catalog.apply_dedup
--   RENAME CONSTRAINT apply_dedup_old_catalog_id_fkey TO apply_dedup_catalog_id_fkey;
-- COMMIT;

-- After apply is verified:
-- DROP TABLE cdc_catalog.apply_dedup_old;
