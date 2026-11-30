#!/usr/bin/env bash
# Smoke: lake.ensure_monthly_partitions never collides on PG's 63-char identifier limit.
# Docs: Obsidian knowledge Docs/docker/datasync-partition-name-truncation.md
set -euo pipefail

ROOT="${DATASYNC_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
cd "$ROOT"
CONFIG="${DATASYNC_CONFIG:-$ROOT/config.json}"

log() { printf '[part-name-smoke] %s\n' "$*"; }
fail() { log "FAIL: $*"; exit 1; }

read -r DL_HOST DL_PORT DL_DB DL_USER DL_PASS <<< "$(
  python3 - "$CONFIG" <<'PY'
import json, sys
dl = json.load(open(sys.argv[1]))["datalake"]
print(dl["host"], dl["port"], dl["database"], dl["user"], dl["password"])
PY
)"

lake_sql() {
  PGPASSWORD="$DL_PASS" psql -h "$DL_HOST" -p "$DL_PORT" -U "$DL_USER" -d "$DL_DB" -v ON_ERROR_STOP=1 -tA -c "$1"
}

lake_file() {
  PGPASSWORD="$DL_PASS" psql -h "$DL_HOST" -p "$DL_PORT" -U "$DL_USER" -d "$DL_DB" -v ON_ERROR_STOP=1 -f "$1" >/dev/null
}

SCHEMA="lake_smoke_part"
# 56-char base → classic suffix _YYYY_MM (7+1) would be 64 → must use short names
LONG_TABLE="outbound_evaluations_v5_proactive_chats_evaluations_v5_bi_report"
# Truncated-as-stored form (63) — parent CREATE will store this anyway
LONG_STORED="$(python3 -c "print('${LONG_TABLE}'[:63])")"

# Apply helpers from the embedded source of truth (no image rebuild required).
log "extract + apply lake helpers from schema_embedded.hpp"
python3 - "$ROOT/cpp/include/schema_embedded.hpp" >/tmp/lake_helpers_smoke.sql <<'PY'
import re, sys
text = open(sys.argv[1], encoding="utf-8").read()
m = re.search(r'R"lake001\((.*?)\)lake001"', text, re.S)
if not m:
    raise SystemExit("could not extract k_lake_helpers raw string")
sys.stdout.write(m.group(1))
PY
lake_file /tmp/lake_helpers_smoke.sql

lake_sql "SELECT lake.monthly_partition_name('short_tbl', '12345'::oid, DATE '2026-11-01');" \
  | grep -qx 'short_tbl_2026_11' || fail "short table should keep classic partition name"

# OID 999001 → short form when base is long
got="$(lake_sql "SELECT lake.monthly_partition_name('${LONG_STORED}', '999001'::oid, DATE '2026-06-01');")"
echo "$got" | grep -qx 'p_999001_202606' || fail "long table June expected p_999001_202606, got: $got"
got2="$(lake_sql "SELECT lake.monthly_partition_name('${LONG_STORED}', '999001'::oid, DATE '2026-11-01');")"
echo "$got2" | grep -qx 'p_999001_202611' || fail "long table Nov expected p_999001_202611, got: $got2"
# Prove the old collision: truncated classic names are identical across months
old_jun="$(python3 -c "print(('${LONG_STORED}' + '_2026_06')[:63])")"
old_nov="$(python3 -c "print(('${LONG_STORED}' + '_2026_11')[:63])")"
[[ "$old_jun" == "$old_nov" ]] || fail "expected classic truncation collision fixture"
[[ "$got" != "$got2" ]] || fail "safe names must differ across months"

log "create long partitioned parent and ensure months"
lake_sql "DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA};"
lake_sql "CREATE TABLE ${SCHEMA}.\"${LONG_TABLE}\" (_dl_load_timestamp timestamptz NOT NULL, id int) PARTITION BY RANGE (_dl_load_timestamp);"

# Parent may be stored truncated — ensure accepts full or truncated name
lake_sql "SELECT lake.ensure_monthly_partitions('${SCHEMA}', '${LONG_TABLE}', 3);"
lake_sql "SELECT lake.ensure_monthly_partitions('${SCHEMA}', '${LONG_STORED}', 3);"

parts="$(lake_sql "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_inherits i ON i.inhrelid=c.oid JOIN pg_class p ON p.oid=i.inhparent JOIN pg_namespace pn ON pn.oid=p.relnamespace WHERE pn.nspname='${SCHEMA}' AND p.relname=left('${LONG_TABLE}',63) ORDER BY 1;")"
count="$(printf '%s\n' "$parts" | grep -c . || true)"
[[ "$count" -ge 4 ]] || fail "expected >=4 monthly partitions, got $count: $parts"

# All names unique and ≤63
printf '%s\n' "$parts" | while read -r name; do
  [[ -n "$name" ]] || continue
  [[ "${#name}" -le 63 ]] || fail "partition name >63: $name"
done
uniq_count="$(printf '%s\n' "$parts" | sort -u | grep -c . || true)"
[[ "$uniq_count" == "$count" ]] || fail "duplicate partition names: $parts"

# Current month must route an insert (no 'no partition found')
lake_sql "INSERT INTO ${SCHEMA}.\"${LONG_STORED}\" (_dl_load_timestamp, id) VALUES (now(), 1);"
# Distinct months must not share a child name (p_<oid>_YYYYMM)
printf '%s\n' "$parts" | grep -E '^p_[0-9]+_[0-9]{6}$' >/dev/null \
  || fail "expected short p_<oid>_<YYYYMM> names for long parent, got: $parts"

log "idempotent re-ensure"
lake_sql "SELECT lake.ensure_monthly_partitions('${SCHEMA}', '${LONG_TABLE}', 3);"

log "cleanup"
lake_sql "DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE;"

log "partition-name-truncation smoke OK"
