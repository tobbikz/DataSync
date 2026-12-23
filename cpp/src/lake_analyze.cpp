#include "lake_analyze.hpp"

#include "capture_common.hpp"
#include "mariadb_schema.hpp"
#include "obs_log.hpp"
#include "pg_conn.hpp"
#include "pipeline_defaults.hpp"

#include <atomic>
#include <chrono>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <winsock2.h>
#else
#include <sys/select.h>
#include <sys/time.h>
#endif

namespace {

std::atomic<bool> g_lake_analyze_enabled{true};
std::mutex g_maint_mu;
std::thread g_maint_thread;
AppConfig g_maint_cfg;
std::atomic<bool> g_maint_started{false};

std::unordered_map<std::string, std::chrono::steady_clock::time_point> g_failed_until;
std::mutex g_failed_mu;

std::string table_key(const std::string& schema, const std::string& table) {
    return schema + "." + table;
}

void warn_analyze(
    PGconn* log_pg,
    const std::string& schema,
    const std::string& table,
    const std::string& error,
    const nlohmann::json& extra = nlohmann::json::object()) {
    nlohmann::json ctx = extra.is_object() ? extra : nlohmann::json::object();
    ctx["error"] = error;
    if (!log_pg) {
        return;
    }
    log_write(log_pg, {
        .level = LogLevel::Warning,
        .component = "lake_analyze",
        .message = "lake ANALYZE failed",
        .source_schema = schema,
        .source_table = table,
        .context = ctx,
    });
}

bool exec_ok(PGconn* pg, const std::string& sql, std::string& error) {
    PGresult* res = PQexec(pg, sql.c_str());
    if (!res) {
        error = pg ? PQerrorMessage(pg) : "null connection";
        return false;
    }
    const auto st = PQresultStatus(res);
    const bool ok = st == PGRES_COMMAND_OK || st == PGRES_TUPLES_OK;
    if (!ok) {
        error = PQresultErrorMessage(res);
        if (error.empty() && pg) {
            error = PQerrorMessage(pg);
        }
    }
    PQclear(res);
    return ok;
}

std::string show_guc(PGconn* pg, const char* name, std::string& error) {
    const std::string sql = std::string("SHOW ") + name;
    PGresult* res = PQexec(pg, sql.c_str());
    std::string value;
    if (!res || PQresultStatus(res) != PGRES_TUPLES_OK || PQntuples(res) < 1) {
        error = res ? PQresultErrorMessage(res) : (pg ? PQerrorMessage(pg) : "null connection");
        if (res) {
            PQclear(res);
        }
        return {};
    }
    value = PQgetvalue(res, 0, 0);
    PQclear(res);
    return value;
}

std::string quote_guc_literal(const std::string& value) {
    std::string out = "'";
    for (char c : value) {
        out += (c == '\'') ? "''" : std::string(1, c);
    }
    out += "'";
    return out;
}

bool restore_guc(PGconn* pg, const char* name, const std::string& value) {
    std::string error;
    const std::string sql = std::string("SET ") + name + " = " + quote_guc_literal(value);
    return exec_ok(pg, sql, error);
}

void wait_readable(PGconn* pg, int timeout_ms) {
    const int fd = PQsocket(pg);
    if (fd < 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(timeout_ms));
        return;
    }
    fd_set readfds;
    FD_ZERO(&readfds);
    FD_SET(fd, &readfds);
    timeval tv;
    tv.tv_sec = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    select(fd + 1, &readfds, nullptr, nullptr, &tv);
}

bool exec_analyze_sql(
    PGconn* pg,
    const std::string& sql,
    bool cancel_on_shutdown,
    std::string& error) {
    if (!cancel_on_shutdown) {
        return exec_ok(pg, sql, error);
    }
    if (!PQsendQuery(pg, sql.c_str())) {
        error = PQerrorMessage(pg);
        return false;
    }
    bool cancelled = false;
    while (true) {
        if (g_shutdown.load() && !cancelled) {
            PGcancel* cancel = PQgetCancel(pg);
            if (cancel) {
                char errbuf[256];
                PQcancel(cancel, errbuf, sizeof(errbuf));
                PQfreeCancel(cancel);
            }
            cancelled = true;
        }
        if (!PQconsumeInput(pg)) {
            error = PQerrorMessage(pg);
            return false;
        }
        if (!PQisBusy(pg)) {
            break;
        }
        wait_readable(pg, 200);
    }
    bool ok = true;
    PGresult* res = nullptr;
    while ((res = PQgetResult(pg)) != nullptr) {
        const auto st = PQresultStatus(res);
        if (st != PGRES_COMMAND_OK && st != PGRES_TUPLES_OK) {
            ok = false;
            error = PQresultErrorMessage(res);
            if (error.empty()) {
                error = PQerrorMessage(pg);
            }
        }
        PQclear(res);
    }
    if (cancelled && !ok && error.empty()) {
        error = "ANALYZE cancelled on shutdown";
    }
    return ok && !cancelled;
}

bool try_advisory_lock(PGconn* pg, long long lock_key) {
    const std::string key = std::to_string(lock_key);
    const char* vals[] = {key.c_str()};
    PGresult* res = PQexecParams(
        pg, "SELECT pg_try_advisory_lock($1::bigint)", 1, nullptr, vals, nullptr, nullptr, 0);
    bool locked = false;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        locked = PQgetvalue(res, 0, 0)[0] == 't';
    }
    if (res) {
        PQclear(res);
    }
    return locked;
}

void advisory_unlock(PGconn* pg, long long lock_key) {
    const std::string key = std::to_string(lock_key);
    const char* vals[] = {key.c_str()};
    PGresult* res = PQexecParams(
        pg, "SELECT pg_advisory_unlock($1::bigint)", 1, nullptr, vals, nullptr, nullptr, 0);
    if (res) {
        PQclear(res);
    }
}

bool skip_failed_recently(const std::string& schema, const std::string& table) {
    std::lock_guard<std::mutex> lock(g_failed_mu);
    const auto it = g_failed_until.find(table_key(schema, table));
    if (it == g_failed_until.end()) {
        return false;
    }
    if (std::chrono::steady_clock::now() >= it->second) {
        g_failed_until.erase(it);
        return false;
    }
    return true;
}

void remember_failure(const std::string& schema, const std::string& table) {
    std::lock_guard<std::mutex> lock(g_failed_mu);
    g_failed_until[table_key(schema, table)] =
        std::chrono::steady_clock::now() +
        std::chrono::hours(pipeline_defaults::kLakeAnalyzeParentFailSkipHours);
}

struct ParentCandidate {
    std::string schema;
    std::string table;
};

std::vector<ParentCandidate> fetch_parent_candidates(PGconn* lake_pg) {
    std::vector<ParentCandidate> out;
    PGresult* res = PQexec(lake_pg, lake_analyze_parent_candidates_sql().c_str());
    if (!res || PQresultStatus(res) != PGRES_TUPLES_OK) {
        if (res) {
            PQclear(res);
        }
        return out;
    }
    for (int i = 0; i < PQntuples(res); ++i) {
        ParentCandidate row;
        row.schema = PQgetvalue(res, i, 0);
        row.table = PQgetvalue(res, i, 1);
        out.push_back(std::move(row));
    }
    PQclear(res);
    return out;
}

void run_parent_analyze_once(PGconn* lake_pg, PGconn* log_pg) {
    if (!lake_analyze_enabled()) {
        return;
    }
    if (!try_advisory_lock(lake_pg, pipeline_defaults::kLakeAnalyzeAdvisoryLockKey)) {
        return;
    }

    const auto started = std::chrono::steady_clock::now();
    const auto deadline =
        started + std::chrono::seconds(pipeline_defaults::kLakeAnalyzeParentRunBudgetSeconds);
    int analyzed = 0;
    int failed = 0;
    int remaining = 0;

    const auto candidates = fetch_parent_candidates(lake_pg);
    for (std::size_t i = 0; i < candidates.size(); ++i) {
        if (g_shutdown.load()) {
            remaining += static_cast<int>(candidates.size() - i);
            break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            remaining += static_cast<int>(candidates.size() - i);
            break;
        }
        const auto& c = candidates[i];
        if (skip_failed_recently(c.schema, c.table)) {
            remaining += 1;
            continue;
        }
        const bool ok = lake_analyze_table(
            lake_pg,
            log_pg,
            c.schema,
            c.table,
            pipeline_defaults::kLakeAnalyzeParentStatementTimeoutMs,
            {},
            true);
        if (ok) {
            analyzed += 1;
        } else {
            failed += 1;
            remember_failure(c.schema, c.table);
        }
    }

    advisory_unlock(lake_pg, pipeline_defaults::kLakeAnalyzeAdvisoryLockKey);

    const auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - started)
                                 .count();
    if (log_pg) {
        log_write(log_pg, {
            .level = failed > 0 ? LogLevel::Warning : LogLevel::Info,
            .component = "lake_analyze",
            .message = "partitioned parent ANALYZE run completed",
            .context = {
                {"analyzed", analyzed},
                {"failed", failed},
                {"remaining", remaining},
                {"duration_ms", duration_ms},
            },
        });
    }
}

void maintenance_loop() {
    AppConfig cfg;
    {
        std::lock_guard<std::mutex> lock(g_maint_mu);
        cfg = g_maint_cfg;
    }
    while (!g_shutdown.load()) {
        try {
            PgConn lake_pg(cfg.datalake.conn_string());
            PgConn log_pg(cfg.datasync.conn_string());
            run_parent_analyze_once(lake_pg.raw, log_pg.raw);
        } catch (...) {
            // Connection failures must not kill the daemon; retry next hour.
        }
        for (int i = 0; i < pipeline_defaults::kLakeAnalyzeParentIntervalSeconds && !g_shutdown.load();
             ++i) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }
}

}  // namespace

void lake_analyze_set_enabled(bool enabled) {
    g_lake_analyze_enabled.store(enabled, std::memory_order_relaxed);
}

bool lake_analyze_enabled() {
    return g_lake_analyze_enabled.load(std::memory_order_relaxed);
}

std::string lake_analyze_sql(
    const std::string& schema,
    const std::string& table,
    const std::vector<std::string>& columns) {
    std::string sql = "ANALYZE " + pg_ident(schema) + "." + pg_ident(table);
    if (!columns.empty()) {
        sql += " (";
        for (std::size_t i = 0; i < columns.size(); ++i) {
            if (i > 0) {
                sql += ", ";
            }
            sql += pg_ident(columns[i]);
        }
        sql += ")";
    }
    return sql;
}

std::string lake_analyze_parent_candidates_sql() {
    const int stale_days = pipeline_defaults::kLakeAnalyzeParentStaleDays;
    return std::string(R"(
SELECT n.nspname, c.relname
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN LATERAL (
    SELECT COALESCE(SUM(ch.reltuples), 0) AS leaf_tuples,
           BOOL_OR(ch.reltuples > 0) AS has_rows
    FROM pg_partition_tree(c.oid) t
    JOIN pg_class ch ON ch.oid = t.relid
    WHERE t.isleaf
) leaves ON true
LEFT JOIN pg_stat_all_tables st ON st.relid = c.oid
WHERE c.relkind = 'p'
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.nspname NOT LIKE 'pg_toast%'
  AND n.nspname NOT LIKE 'pg_temp%'
  AND leaves.has_rows
  AND (pg_has_role(c.relowner, 'USAGE') OR has_table_privilege(c.oid, 'MAINTAIN'))
  AND (
    NOT EXISTS (SELECT 1 FROM pg_statistic s WHERE s.starelid = c.oid)
    OR st.last_analyze IS NULL
    OR st.last_analyze < now() - interval ')") +
           std::to_string(stale_days) + R"( days'
  )
ORDER BY
  (NOT EXISTS (SELECT 1 FROM pg_statistic s WHERE s.starelid = c.oid)) DESC,
  leaves.leaf_tuples DESC
)";
}

bool lake_analyze_table(
    PGconn* lake_pg,
    PGconn* log_pg,
    const std::string& schema,
    const std::string& table,
    int statement_timeout_ms,
    const std::vector<std::string>& columns,
    bool cancel_on_shutdown) {
    try {
        if (!lake_analyze_enabled()) {
            return true;
        }
        if (!lake_pg || PQstatus(lake_pg) != CONNECTION_OK) {
            warn_analyze(log_pg, schema, table, "lake connection is not usable");
            return false;
        }
        if (PQtransactionStatus(lake_pg) != PQTRANS_IDLE) {
            warn_analyze(log_pg, schema, table, "ANALYZE skipped: lake connection is in a transaction");
            return false;
        }

        std::string error;
        const std::string prev_lock = show_guc(lake_pg, "lock_timeout", error);
        if (!error.empty()) {
            warn_analyze(log_pg, schema, table, error);
            return false;
        }
        error.clear();
        const std::string prev_stmt = show_guc(lake_pg, "statement_timeout", error);
        if (!error.empty()) {
            warn_analyze(log_pg, schema, table, error);
            return false;
        }

        const std::string lock_sql =
            "SET lock_timeout = '" +
            std::to_string(pipeline_defaults::kLakeAnalyzeLockTimeoutMs) + "ms'";
        const std::string stmt_sql =
            "SET statement_timeout = '" + std::to_string(statement_timeout_ms) + "ms'";
        bool ok = exec_ok(lake_pg, lock_sql, error);
        if (ok) {
            ok = exec_ok(lake_pg, stmt_sql, error);
        }
        if (ok) {
            ok = exec_analyze_sql(
                lake_pg, lake_analyze_sql(schema, table, columns), cancel_on_shutdown, error);
        }

        restore_guc(lake_pg, "lock_timeout", prev_lock);
        restore_guc(lake_pg, "statement_timeout", prev_stmt);

        if (!ok) {
            warn_analyze(log_pg, schema, table, error.empty() ? "ANALYZE failed" : error);
            return false;
        }
        return true;
    } catch (const std::exception& ex) {
        warn_analyze(log_pg, schema, table, ex.what());
        return false;
    } catch (...) {
        warn_analyze(log_pg, schema, table, "unknown ANALYZE error");
        return false;
    }
}

void lake_analyze_after_full_load(
    PGconn* lake_pg,
    PGconn* log_pg,
    const std::string& schema,
    const std::string& table) {
    if (!lake_analyze_enabled()) {
        return;
    }
    lake_analyze_table(
        lake_pg,
        log_pg,
        schema,
        table,
        pipeline_defaults::kLakeAnalyzeFullLoadStatementTimeoutMs);
}

void lake_analyze_changed_columns(
    PGconn* lake_pg,
    PGconn* log_pg,
    const std::string& schema,
    const std::string& table,
    const std::vector<std::string>& columns) {
    if (!lake_analyze_enabled() || columns.empty()) {
        return;
    }
    lake_analyze_table(
        lake_pg,
        log_pg,
        schema,
        table,
        pipeline_defaults::kLakeAnalyzeDdlStatementTimeoutMs,
        columns);
}

void start_lake_analyze_maintenance(const AppConfig& cfg) {
    lake_analyze_set_enabled(cfg.cdc.lake_analyze);
    std::lock_guard<std::mutex> lock(g_maint_mu);
    if (g_maint_started.load()) {
        return;
    }
    g_maint_cfg = cfg;
    g_maint_started.store(true);
    g_maint_thread = std::thread(maintenance_loop);
}

void stop_lake_analyze_maintenance() {
    std::thread local;
    {
        std::lock_guard<std::mutex> lock(g_maint_mu);
        if (!g_maint_started.load()) {
            return;
        }
        local = std::move(g_maint_thread);
        g_maint_started.store(false);
    }
    if (local.joinable()) {
        local.join();
    }
}
