-- Hotfix for lake.ensure_monthly_partitions (DataLake / datalake).
-- Root cause: full-load renames parent → *_dsflprev but partition children keep
-- names like calls_logs_2026_12. ensure then CREATE IF NOT EXISTS no-ops and the
-- new parent stays empty → RAISE no partition covering.
-- This function uses p_<parent_oid>_<YYYYMM> when the classic name is taken by a
-- non-child. Pair with the C++ preserve_lake_table_snapshot child-rename fix on
-- the next DataSync binary for clean classic names after snapshot.
-- Does not drop QMetrics data partitions.

CREATE SCHEMA IF NOT EXISTS lake;

DROP FUNCTION IF EXISTS lake.month_bounds(date);
CREATE OR REPLACE FUNCTION lake.month_bounds(p_month date)
RETURNS TABLE(month_start timestamptz, month_end timestamptz)
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT timezone('UTC', date_trunc('month', p_month::timestamp)),
         timezone('UTC', date_trunc('month', p_month::timestamp) + interval '1 month');
$$;

CREATE OR REPLACE FUNCTION lake.partition_range_datum_ts(p_datum text)
RETURNS timestamptz
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
    kind integer;
    raw text;
    parts text[];
    i integer;
    b integer;
    acc numeric := 0;
    scale numeric := 1;
    micros bigint;
BEGIN
    IF p_datum IS NULL THEN
        RETURN NULL;
    END IF;
    kind := NULLIF(substring(p_datum from ':kind (-?[0-9]+)'), '')::integer;
    IF kind IS DISTINCT FROM 0 THEN
        RETURN NULL;
    END IF;
    raw := substring(p_datum from ':constvalue [0-9]+ \[([^\]]+)\]');
    IF raw IS NULL OR btrim(raw) = '' THEN
        RETURN NULL;
    END IF;
    parts := regexp_split_to_array(btrim(raw), E'\\s+');
    IF parts IS NULL OR coalesce(array_length(parts, 1), 0) < 1 THEN
        RETURN NULL;
    END IF;
    FOR i IN 1..array_length(parts, 1) LOOP
        b := parts[i]::integer;
        IF b < 0 THEN
            b := b + 256;
        END IF;
        acc := acc + (b * scale);
        scale := scale * 256;
    END LOOP;
    IF acc >= 9223372036854775808::numeric THEN
        acc := acc - 18446744073709551616::numeric;
    END IF;
    micros := acc::bigint;
    RETURN (TIMESTAMP '2000-01-01 00:00:00' AT TIME ZONE 'UTC')
        + (micros * INTERVAL '1 microsecond');
END;
$$;

CREATE OR REPLACE FUNCTION lake.partition_covers_timestamptz(p_child oid, p_ts timestamptz)
RETURNS boolean
LANGUAGE plpgsql
STABLE
AS $$
DECLARE
    raw text;
    lower_node text;
    upper_node text;
    lower_kind integer;
    upper_kind integer;
    lower_ts timestamptz;
    upper_ts timestamptz;
BEGIN
    IF p_child IS NULL OR p_ts IS NULL THEN
        RETURN false;
    END IF;
    SELECT c.relpartbound::text
      INTO raw
      FROM pg_class c
     WHERE c.oid = p_child
       AND c.relispartition;
    IF raw IS NULL OR raw LIKE '%:is_default true%' OR raw NOT LIKE '%:strategy r%' THEN
        RETURN false;
    END IF;
    lower_node := substring(raw from ':lowerdatums \((.*)\) :upperdatums');
    upper_node := substring(raw from ':upperdatums \((.*)\) :location');
    lower_kind := NULLIF(substring(lower_node from ':kind (-?[0-9]+)'), '')::integer;
    upper_kind := NULLIF(substring(upper_node from ':kind (-?[0-9]+)'), '')::integer;
    IF lower_kind IS DISTINCT FROM -1 THEN
        lower_ts := lake.partition_range_datum_ts(lower_node);
        IF lower_ts IS NULL OR p_ts < lower_ts THEN
            RETURN false;
        END IF;
    END IF;
    IF upper_kind = 1 THEN
        RETURN true;
    END IF;
    upper_ts := lake.partition_range_datum_ts(upper_node);
    IF upper_ts IS NULL THEN
        RETURN false;
    END IF;
    RETURN p_ts < upper_ts;
END;
$$;

DROP FUNCTION IF EXISTS lake.ensure_monthly_partitions(text, text, integer);
CREATE OR REPLACE FUNCTION lake.ensure_monthly_partitions(
    p_schema text,
    p_table text,
    p_months_ahead integer DEFAULT 3
)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    parent_oid oid;
    parent_reg regclass;
    parent_relname name;
    months integer := GREATEST(1, COALESCE(p_months_ahead, 3));
    anchor date := date_trunc('month', CURRENT_DATE)::date;
    month_cursor date;
    part_name text;
    bounds record;
    covered boolean;
BEGIN
    IF p_schema IS NULL OR btrim(p_schema) = '' OR p_table IS NULL OR btrim(p_table) = '' THEN
        RAISE EXCEPTION 'ensure_monthly_partitions: schema and table are required';
    END IF;

    parent_relname := left(p_table, 63);

    SELECT c.oid, format('%I.%I', n.nspname, c.relname)::regclass
      INTO parent_oid, parent_reg
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = p_schema
       AND c.relname = parent_relname
       AND c.relkind = 'p';

    IF parent_oid IS NULL THEN
        RAISE EXCEPTION 'ensure_monthly_partitions: partitioned parent %.% not found', p_schema, p_table;
    END IF;

    FOR i IN 0..months LOOP
        month_cursor := (anchor + (i || ' months')::interval)::date;
        SELECT * INTO bounds FROM lake.month_bounds(month_cursor);
        part_name := lake.monthly_partition_name(parent_relname, parent_oid, month_cursor);

        SELECT EXISTS (
            SELECT 1
              FROM pg_inherits i
              JOIN pg_class c ON c.oid = i.inhrelid
             WHERE i.inhparent = parent_oid
               AND c.relispartition
               AND (
                    c.relname = part_name
                    OR lake.partition_covers_timestamptz(c.oid, bounds.month_start)
                   )
        ) INTO covered;

        IF covered THEN
            CONTINUE;
        END IF;

        IF EXISTS (
            SELECT 1
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = p_schema
               AND c.relname = part_name
               AND NOT EXISTS (
                     SELECT 1
                       FROM pg_inherits i
                      WHERE i.inhrelid = c.oid
                        AND i.inhparent = parent_oid
                   )
        ) THEN
            part_name := 'p_' || parent_oid::text || '_' || to_char(month_cursor, 'YYYYMM');
        END IF;

        BEGIN
            EXECUTE format(
                'CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %s FOR VALUES FROM (%L) TO (%L)',
                p_schema,
                part_name,
                parent_reg,
                bounds.month_start,
                bounds.month_end
            );
        EXCEPTION
            WHEN duplicate_table THEN
                NULL;
            WHEN invalid_table_definition THEN
                IF SQLERRM LIKE '%overlap%' OR SQLERRM LIKE '%already exists%' THEN
                    NULL;
                ELSE
                    RAISE;
                END IF;
        END;
    END LOOP;

    SELECT * INTO bounds FROM lake.month_bounds(anchor);
    part_name := lake.monthly_partition_name(parent_relname, parent_oid, anchor);
    SELECT EXISTS (
        SELECT 1
          FROM pg_inherits i
          JOIN pg_class c ON c.oid = i.inhrelid
         WHERE i.inhparent = parent_oid
           AND c.relispartition
           AND (
                c.relname = part_name
                OR c.relname = ('p_' || parent_oid::text || '_' || to_char(anchor, 'YYYYMM'))
                OR lake.partition_covers_timestamptz(c.oid, bounds.month_start)
               )
    ) INTO covered;

    IF NOT covered THEN
        RAISE EXCEPTION
            'ensure_monthly_partitions: no partition covering % for %.% (catalog/table may need short child names)',
            anchor, p_schema, p_table;
    END IF;
END;
$$;

-- Smoke under the same call shape DataSync uses.
SELECT lake.ensure_monthly_partitions('QMetrics', 'calls_logs', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'agents', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'agents_20260116', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'agents_20260123', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'agents_20260210', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'agents_20260212', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'calls_logs_full', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'qm_pauses', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'qm_sessions', 3);
SELECT lake.ensure_monthly_partitions('QMetrics', 'scheduled_executions', 3);
