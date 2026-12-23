#pragma once

#include "config.hpp"

#include <libpq-fe.h>

#include <string>
#include <vector>

/** Process-wide kill switch mirrored from `cdc.lake_analyze` (default true). */
void lake_analyze_set_enabled(bool enabled);
bool lake_analyze_enabled();

/**
 * Build `ANALYZE schema.table` or `ANALYZE schema.table (col, ...)`.
 * Identifiers are quoted with pg_ident. Empty columns means the whole table.
 */
std::string lake_analyze_sql(
    const std::string& schema,
    const std::string& table,
    const std::vector<std::string>& columns = {});

/** Candidate SQL for partitioned parents that need statistics. */
std::string lake_analyze_parent_candidates_sql();

/**
 * ANALYZE one lake table on `lake_pg`. Never throws.
 * Must run outside an open transaction. Uses lock_timeout 5s and the caller
 * statement_timeout; both are restored afterwards. Failures log a Warning on
 * `log_pg` (catalog) and return false.
 *
 * When `cancel_on_shutdown` is true, a set g_shutdown cancels the running ANALYZE.
 */
bool lake_analyze_table(
    PGconn* lake_pg,
    PGconn* log_pg,
    const std::string& schema,
    const std::string& table,
    int statement_timeout_ms,
    const std::vector<std::string>& columns = {},
    bool cancel_on_shutdown = false);

/** Full ANALYZE after a successful load. No-op when the kill switch is off. */
void lake_analyze_after_full_load(
    PGconn* lake_pg,
    PGconn* log_pg,
    const std::string& schema,
    const std::string& table);

/** ANALYZE only columns whose type just changed. No-op when empty or disabled. */
void lake_analyze_changed_columns(
    PGconn* lake_pg,
    PGconn* log_pg,
    const std::string& schema,
    const std::string& table,
    const std::vector<std::string>& columns);

/** Start the hourly partitioned-parent ANALYZE thread (own lake + catalog connections). */
void start_lake_analyze_maintenance(const AppConfig& cfg);

/** Join the maintenance thread. Safe to call if it was never started. */
void stop_lake_analyze_maintenance();
