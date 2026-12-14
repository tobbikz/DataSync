#include "schema_migrate.hpp"

#include "obs_log.hpp"
#include "pg_conn.hpp"
#include "schema_embedded.hpp"

#include <cstdlib>
#include <stdexcept>
#include <string>

namespace {

bool exec_ok(PGconn* pg, const char* sql) {
    PGresult* res = PQexec(pg, sql);
    const bool ok = res && (PQresultStatus(res) == PGRES_COMMAND_OK || PQresultStatus(res) == PGRES_TUPLES_OK);
    if (res) {
        PQclear(res);
    }
    return ok;
}

nlohmann::json blocked_lock_context(PGconn* pg) {
    nlohmann::json ctx = nlohmann::json::object();
    if (!pg) {
        return ctx;
    }
    PGresult* res = PQexec(
        pg,
        R"(
        SELECT a.pid,
               COALESCE(c.relname, '') AS blocked_relation,
               COALESCE(pg_blocking_pids(a.pid)::text, '{}') AS blocking_pids
        FROM pg_stat_activity a
        LEFT JOIN pg_locks l ON l.pid = a.pid AND NOT l.granted
        LEFT JOIN pg_class c ON c.oid = l.relation
        WHERE a.pid = pg_backend_pid()
        LIMIT 1
        )");
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        ctx["pid"] = std::atoi(PQgetvalue(res, 0, 0));
        ctx["blocked_relation"] = PQgetvalue(res, 0, 1);
        ctx["blocking_pids"] = PQgetvalue(res, 0, 2);
    }
    if (res) {
        PQclear(res);
    }
    return ctx;
}

void exec_schema_sql(PGconn* pg, const std::string_view& sql, const std::string_view& label) {
    if (sql.empty()) {
        return;
    }
    exec_ok(pg, "SET lock_timeout = '8s'");
    PGresult* res = PQexec(pg, std::string(sql).c_str());
    if (!res || PQresultStatus(res) != PGRES_COMMAND_OK) {
        const std::string err = pg ? PQerrorMessage(pg) : "null connection";
        const bool lock_wait = err.find("lock timeout") != std::string::npos ||
                               err.find("canceling statement due to lock timeout") != std::string::npos;
        if (lock_wait) {
            auto ctx = blocked_lock_context(pg);
            ctx["script"] = std::string(label);
            ctx["error"] = err;
            log_write(pg, {
                .level = LogLevel::Warning,
                .component = "schema_migrate",
                .message = "schema ensure waiting on lock",
                .context = ctx,
            });
            exec_ok(pg, "SET lock_timeout = '0'");
            if (res) {
                PQclear(res);
            }
            res = PQexec(pg, std::string(sql).c_str());
        }
        if (!res || PQresultStatus(res) != PGRES_COMMAND_OK) {
            const std::string retry_err = pg ? PQerrorMessage(pg) : "null connection";
            if (res) {
                PQclear(res);
            }
            exec_ok(pg, "SET lock_timeout = '0'");
            throw std::runtime_error(
                "schema migration failed in " + std::string(label) + ": " + retry_err);
        }
    }
    PQclear(res);
    exec_ok(pg, "SET lock_timeout = '0'");
}

bool schema_reset_enabled() {
    if (const char* env = std::getenv("DATASYNC_SCHEMA_RESET")) {
        return env[0] == '1' && env[1] == '\0';
    }
    return false;
}

bool catalog_schema_current(PGconn* pg) {
    PGresult* res = PQexec(
        pg,
        R"(
        SELECT
          to_regclass('cdc_catalog.catalog') IS NOT NULL
          AND to_regclass('cdc_catalog.apply_dedup') IS NOT NULL
          AND to_regclass('cdc_catalog.full_load_checkpoint') IS NOT NULL
          AND to_regclass('cdc_catalog.gap_events') IS NOT NULL
          AND EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'cdc_catalog' AND table_name = 'catalog'
              AND column_name = 'snapshot_mode'
          )
          AND EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'cdc_catalog' AND table_name = 'full_load_checkpoint'
              AND column_name = 'slice_begin'
          )
          AND NOT EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_schema = 'cdc_catalog' AND table_name = 'catalog'
              AND column_name = 'hot'
          )
        )");
    bool current = false;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        current = PQgetvalue(res, 0, 0)[0] == 't';
    }
    if (res) {
        PQclear(res);
    }
    return current;
}

}  // namespace

void ensure_cdc_catalog_schema(PGconn* pg) {
    if (!pg || PQstatus(pg) != CONNECTION_OK) {
        throw std::runtime_error("ensure_cdc_catalog_schema: PostgreSQL connection not ready");
    }

    const bool reset = schema_reset_enabled();
    const auto scripts = schema_embedded::cdc_catalog_scripts();
    std::size_t applied = 0;
    std::size_t skipped = 0;

    for (const auto& script : scripts) {
        if (script.destructive && !reset) {
            continue;
        }
        const bool is_tables =
            script.filename == "020_tables.sql" || script.filename == "021_apply_dedup.sql";
        if (!reset && is_tables && catalog_schema_current(pg)) {
            ++skipped;
            continue;
        }
        exec_schema_sql(pg, script.sql, script.filename);
        ++applied;
    }

    log_write(pg, {
        .level = LogLevel::Info,
        .component = "schema_migrate",
        .message = reset ? "cdc_catalog schema reset and migrated" : "cdc_catalog schema ensured",
        .context = {{"source", "embedded"}, {"files", applied}, {"skipped", skipped}, {"reset", reset}},
    });
}

void ensure_lake_schema(PGconn* pg) {
    if (!pg || PQstatus(pg) != CONNECTION_OK) {
        throw std::runtime_error("ensure_lake_schema: PostgreSQL connection not ready");
    }

    const auto sql = schema_embedded::lake_helpers_sql();
    exec_schema_sql(pg, sql, "lake/010_helpers.sql");

    log_write(pg, {
        .level = LogLevel::Info,
        .component = "schema_migrate",
        .message = "lake schema ensured",
        .context = {{"source", "embedded"}},
    });
}
