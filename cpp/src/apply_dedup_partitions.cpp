#include "apply_dedup_partitions.hpp"

#include "obs_log.hpp"
#include "pipeline_defaults.hpp"

#include <cstdlib>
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

void warn(PGconn* pg, const std::string& message, nlohmann::json context = nlohmann::json::object()) {
    log_write(pg, {
        .level = LogLevel::Warning,
        .component = "apply_dedup_partitions",
        .message = message,
        .context = std::move(context),
    });
}

}  // namespace

void maintain_apply_dedup_partitions(PGconn* pg) {
    if (!pg || PQstatus(pg) != CONNECTION_OK) {
        return;
    }

    if (!exec_ok(pg, "SET lock_timeout = '5s'")) {
        warn(pg, "apply_dedup partition maintenance could not set lock_timeout",
             {{"error", PQerrorMessage(pg)}});
        return;
    }

    PGresult* kind_res = PQexec(
        pg,
        "SELECT c.relkind"
        " FROM pg_class c"
        " JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname = 'cdc_catalog' AND c.relname = 'apply_dedup'");
    if (!kind_res || PQresultStatus(kind_res) != PGRES_TUPLES_OK) {
        warn(pg, "apply_dedup partition maintenance could not read relkind",
             {{"error", kind_res ? PQresultErrorMessage(kind_res) : PQerrorMessage(pg)}});
        if (kind_res) {
            PQclear(kind_res);
        }
        exec_ok(pg, "RESET lock_timeout");
        return;
    }
    if (PQntuples(kind_res) < 1) {
        PQclear(kind_res);
        warn(pg, "cdc_catalog.apply_dedup is missing; partition maintenance skipped");
        exec_ok(pg, "RESET lock_timeout");
        return;
    }
    const char relkind = PQgetvalue(kind_res, 0, 0)[0];
    PQclear(kind_res);

    if (relkind == 'r') {
        warn(pg,
             "cdc_catalog.apply_dedup is still a regular table; partition maintenance skipped. "
             "Stop DataSync and run tools/sql/apply_dedup_partition_swap.sql");
        exec_ok(pg, "RESET lock_timeout");
        return;
    }
    if (relkind != 'p') {
        warn(pg, "cdc_catalog.apply_dedup has unexpected relkind; partition maintenance skipped",
             {{"relkind", std::string(1, relkind)}});
        exec_ok(pg, "RESET lock_timeout");
        return;
    }

    PGresult* today_res = PQexec(
        pg,
        "SELECT EXTRACT(YEAR FROM (now() AT TIME ZONE 'UTC'))::int,"
        " EXTRACT(MONTH FROM (now() AT TIME ZONE 'UTC'))::int,"
        " EXTRACT(DAY FROM (now() AT TIME ZONE 'UTC'))::int");
    if (!today_res || PQresultStatus(today_res) != PGRES_TUPLES_OK || PQntuples(today_res) < 1) {
        warn(pg, "apply_dedup partition maintenance could not read UTC date",
             {{"error", today_res ? PQresultErrorMessage(today_res) : PQerrorMessage(pg)}});
        if (today_res) {
            PQclear(today_res);
        }
        exec_ok(pg, "RESET lock_timeout");
        return;
    }
    const int year = std::atoi(PQgetvalue(today_res, 0, 0));
    const int month = std::atoi(PQgetvalue(today_res, 0, 1));
    const int day = std::atoi(PQgetvalue(today_res, 0, 2));
    PQclear(today_res);

    bool failed = false;
    for (int offset = 0; offset <= pipeline_defaults::kApplyDedupPartitionDaysAhead; ++offset) {
        const UtcDayBound bound = utc_day_bound(year, month, day, offset);
        const std::string sql =
            "CREATE TABLE IF NOT EXISTS cdc_catalog." + bound.partition_name +
            " PARTITION OF cdc_catalog.apply_dedup FOR VALUES FROM ('" + bound.from_utc +
            "') TO ('" + bound.to_utc + "')";
        if (!exec_ok(pg, sql.c_str())) {
            warn(pg, "apply_dedup create partition failed",
                 {{"partition", bound.partition_name}, {"error", PQerrorMessage(pg)}});
            failed = true;
            break;
        }
    }

    if (!failed) {
        const std::string retention = std::to_string(pipeline_defaults::kApplyDedupRetentionDays);
        const std::string list_sql =
            "SELECT c.relname,"
            " (regexp_match(pg_get_expr(c.relpartbound, c.oid), 'TO \\(''([^'']+)''\\)'))[1]"
            " FROM pg_inherits i"
            " JOIN pg_class c ON c.oid = i.inhrelid"
            " JOIN pg_class p ON p.oid = i.inhparent"
            " JOIN pg_namespace n ON n.oid = p.relnamespace"
            " WHERE n.nspname = 'cdc_catalog' AND p.relname = 'apply_dedup'"
            " AND pg_get_expr(c.relpartbound, c.oid) <> 'DEFAULT'";
        PGresult* parts = PQexec(pg, list_sql.c_str());
        if (!parts || PQresultStatus(parts) != PGRES_TUPLES_OK) {
            warn(pg, "apply_dedup list partitions failed",
                 {{"error", parts ? PQresultErrorMessage(parts) : PQerrorMessage(pg)}});
            failed = true;
        } else {
            for (int i = 0; i < PQntuples(parts); ++i) {
                const std::string name = PQgetvalue(parts, i, 0);
                const std::string upper = PQgetvalue(parts, i, 1);
                if (name.rfind("apply_dedup_p", 0) != 0 || upper.empty()) {
                    continue;
                }
                const std::string check_sql =
                    "SELECT ('" + upper + "')::timestamptz < (now() - interval '" + retention + " days')";
                PGresult* old = PQexec(pg, check_sql.c_str());
                const bool drop = old && PQresultStatus(old) == PGRES_TUPLES_OK && PQntuples(old) > 0
                    && PQgetvalue(old, 0, 0)[0] == 't';
                if (old) {
                    PQclear(old);
                }
                if (!drop) {
                    continue;
                }
                const std::string drop_sql = "DROP TABLE IF EXISTS cdc_catalog." + name;
                if (!exec_ok(pg, drop_sql.c_str())) {
                    warn(pg, "apply_dedup drop partition failed",
                         {{"partition", name}, {"error", PQerrorMessage(pg)}});
                    failed = true;
                    break;
                }
            }
        }
        if (parts) {
            PQclear(parts);
        }
    }

    if (!failed) {
        const std::string retention = std::to_string(pipeline_defaults::kApplyDedupRetentionDays);
        const std::string prune_sql =
            "DELETE FROM cdc_catalog.apply_dedup_default"
            " WHERE applied_at < (now() - interval '" + retention + " days')";
        PGresult* pruned = PQexec(pg, prune_sql.c_str());
        if (!pruned || PQresultStatus(pruned) != PGRES_COMMAND_OK) {
            warn(pg, "apply_dedup DEFAULT prune failed",
                 {{"error", pruned ? PQresultErrorMessage(pruned) : PQerrorMessage(pg)}});
            failed = true;
        }
        if (pruned) {
            PQclear(pruned);
        }
    }

    if (!failed) {
        PGresult* def = PQexec(pg, "SELECT EXISTS (SELECT 1 FROM cdc_catalog.apply_dedup_default LIMIT 1)");
        if (def && PQresultStatus(def) == PGRES_TUPLES_OK && PQntuples(def) > 0
            && PQgetvalue(def, 0, 0)[0] == 't') {
            warn(pg, "cdc_catalog.apply_dedup DEFAULT partition has rows");
        }
        if (def) {
            PQclear(def);
        }
    }

    exec_ok(pg, "RESET lock_timeout");
    if (failed) {
        warn(pg, "apply_dedup partition maintenance failed; will retry next hour");
    }
}
