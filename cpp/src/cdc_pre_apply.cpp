#include "cdc_pre_apply.hpp"

#include "capture_common.hpp"
#include "mariadb_kafka_capture.hpp"
#include "mongo_conn.hpp"
#include "mongo_kafka_capture.hpp"
#include "mongo_lake.hpp"
#include "mssql_kafka_capture.hpp"
#include "mssql_lake.hpp"
#include "mariadb_schema.hpp"
#include "mariadb_conn.hpp"
#include "mariadb_ddl_sync.hpp"
#include "obs_log.hpp"
#include "pg_conn.hpp"
#include "pipeline_defaults.hpp"

#ifdef HAVE_FREETDS
#include "mssql_conn.hpp"
#include "mssql_ddl_sync.hpp"
#include "mssql_schema.hpp"
#endif

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

namespace {

int sync_mariadb_columns_for_conn(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id,
    int daemon_round) {
    const MariaDbSource* source = find_mariadb_source(cfg, conn_id);
    if (!source) {
        return 0;
    }
    if (!pipeline_defaults::kDdlSyncColumns) {
        return 0;
    }

    const std::string round_str = std::to_string(daemon_round);
    const char* vals[] = {conn_id.c_str(), round_str.c_str()};
    PGresult* res = PQexecParams(
        log_pg,
        R"(
        SELECT c.source_schema, c.source_table, c.catalog_id, COALESCE(c.pk_columns, '')
        FROM cdc_catalog.catalog c
        WHERE c.conn_id = $1 AND c.db_engine = 'mariadb' AND c.active = true
          AND c.cdc_enabled = true
          AND (
            c.last_error IS NOT NULL
            OR (c.catalog_id % 20) = ($2::bigint % 20)
            OR EXISTS (
              SELECT 1 FROM cdc_catalog.apply_position ap
              WHERE ap.catalog_id = c.catalog_id
                AND ap.status = 'quarantined'::cdc_catalog.cdc_health_status
            )
          )
        )",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    if (!res || PQresultStatus(res) != PGRES_TUPLES_OK) {
        if (res) {
            PQclear(res);
        }
        return 0;
    }

    int synced = 0;
    try {
        MariaDbConn mysql(*source);
        PgConn lake_pg(cfg.datalake.conn_string());
        if (!lake_pg.raw) {
            PQclear(res);
            return 0;
        }
        for (int i = 0; i < PQntuples(res); ++i) {
            const std::string schema = PQgetvalue(res, i, 0);
            const std::string table = PQgetvalue(res, i, 1);
            const long long catalog_id = std::atoll(PQgetvalue(res, i, 2));
            const auto pk_cols = split_pk_columns(PQgetvalue(res, i, 3));
            const auto ddl = sync_mariadb_columns_to_lake(
                lake_pg.raw, mysql.handle, schema, table, log_pg, catalog_id, pk_cols);
            if (!ddl.drift_reason.empty()) {
                log_write(log_pg, {
                    .level = LogLevel::Warning,
                    .component = "cdc_kafka_mariadb_ddl",
                    .message = "schema drift needs full-load reboot",
                    .batch_id = batch_id,
                    .conn_id = conn_id,
                    .source_schema = schema,
                    .source_table = table,
                    .context = {{"reason", ddl.drift_reason}, {"flagged", ddl.full_load_requested}},
                });
            }
            if (ddl.columns_added > 0 || ddl.columns_widened > 0 || ddl.columns_dropped > 0) {
                synced += 1;
                log_write(log_pg, {
                    .level = LogLevel::Info,
                    .component = "cdc_kafka_mariadb_ddl",
                    .message = "mariadb ddl sync columns updated",
                    .batch_id = batch_id,
                    .conn_id = conn_id,
                    .source_schema = schema,
                    .source_table = table,
                    .context = {
                        {"columns_added", ddl.columns_added},
                        {"columns_widened", ddl.columns_widened},
                        {"columns_dropped", ddl.columns_dropped},
                    },
                });
            }
        }
        PQclear(res);
    } catch (const std::exception& ex) {
        PQclear(res);
        log_write(log_pg, {
            .level = LogLevel::Error,
            .component = "cdc_kafka_mariadb_ddl",
            .message = "mariadb connect failed during pre-apply ddl sync",
            .batch_id = batch_id,
            .conn_id = conn_id,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
            .context = {{"error", ex.what()}},
        });
        return -1;
    }
    return synced;
}

PreApplyCycleResult run_mariadb_pre_apply(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id,
    int daemon_round) {
    PreApplyCycleResult result;
    result.payload = {
        {"batch_id", batch_id},
        {"conn_id", conn_id},
        {"db_engine", "mariadb"},
        {"daemon_round", daemon_round},
        {"ddl_sync_mode", "incremental"},
    };

    try {
        const int ddl_synced =
            sync_mariadb_columns_for_conn(cfg, log_pg, conn_id, batch_id, daemon_round);
        if (ddl_synced < 0) {
            result.errors += 1;
        } else if (ddl_synced > 0) {
            result.payload["ddl_sync"] = {{"tables", ddl_synced}};
        }
    } catch (const std::exception& ex) {
        result.errors += 1;
        log_write(log_pg, {
            .level = LogLevel::Error,
            .component = "cdc_kafka_mariadb_ddl",
            .message = "mariadb pre-apply ddl sync failed",
            .batch_id = batch_id,
            .conn_id = conn_id,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
            .context = {{"error", ex.what()}},
        });
    }
    return result;
}

#ifdef HAVE_FREETDS
int sync_mssql_columns_for_conn(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id,
    int daemon_round) {
    const MssqlSource* source = find_mssql_source(cfg, conn_id);
    if (!source) {
        return 0;
    }
    const std::string round_str = std::to_string(daemon_round);
    const char* vals[] = {conn_id.c_str(), round_str.c_str()};
    PGresult* res = PQexecParams(
        log_pg,
        R"(
        SELECT c.source_database, c.source_schema, c.source_table, c.catalog_id, COALESCE(c.pk_columns, '')
        FROM cdc_catalog.catalog c
        WHERE c.conn_id = $1 AND c.db_engine = 'mssql' AND c.active = true
          AND c.cdc_enabled = true
          AND (
            c.last_error IS NOT NULL
            OR (c.catalog_id % 20) = ($2::bigint % 20)
            OR EXISTS (
              SELECT 1 FROM cdc_catalog.apply_position ap
              WHERE ap.catalog_id = c.catalog_id
                AND ap.status = 'quarantined'::cdc_catalog.cdc_health_status
            )
          )
        )",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    if (!res || PQresultStatus(res) != PGRES_TUPLES_OK) {
        if (res) {
            PQclear(res);
        }
        return 0;
    }
    const bool has_res = true;

    int synced = 0;
    try {
        MssqlConn mssql(*source);
        PgConn lake_pg(cfg.datalake.conn_string());
        for (int i = 0; i < PQntuples(res); ++i) {
            const std::string db = PQgetvalue(res, i, 0);
            const std::string schema = PQgetvalue(res, i, 1);
            const std::string table = PQgetvalue(res, i, 2);
            const long long catalog_id = std::atoll(PQgetvalue(res, i, 3));
            const auto pk_cols = split_pk_columns(PQgetvalue(res, i, 4));
            if (!pipeline_defaults::kDdlSyncColumns) {
                continue;
            }
            const auto ddl = sync_mssql_columns_to_lake(
                lake_pg.raw, mssql, db, schema, table, log_pg, catalog_id, pk_cols);
            if (!ddl.drift_reason.empty()) {
                log_write(log_pg, {
                    .level = LogLevel::Warning,
                    .component = "cdc_kafka_mssql_ddl",
                    .message = "schema drift needs full-load reboot",
                    .batch_id = batch_id,
                    .conn_id = conn_id,
                    .source_schema = schema,
                    .source_table = table,
                    .context = {{"reason", ddl.drift_reason}, {"flagged", ddl.full_load_requested}},
                });
            }
            if (ddl.columns_added > 0 || ddl.columns_widened > 0 || ddl.columns_dropped > 0) {
                synced += 1;
                log_write(log_pg, {
                    .level = LogLevel::Info,
                    .component = "cdc_kafka_mssql_ddl",
                    .message = "mssql ddl sync columns updated",
                    .batch_id = batch_id,
                    .conn_id = conn_id,
                    .source_schema = schema,
                    .source_table = table,
                    .context = {
                        {"columns_added", ddl.columns_added},
                        {"columns_widened", ddl.columns_widened},
                        {"columns_dropped", ddl.columns_dropped},
                    },
                });
            }
        }
        PQclear(res);
    } catch (const std::exception& ex) {
        if (has_res) PQclear(res);
        log_write(log_pg, {
            .level = LogLevel::Error,
            .component = "cdc_kafka_mssql_ddl",
            .message = "mssql connect failed during pre-apply ddl sync",
            .batch_id = batch_id,
            .conn_id = conn_id,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
            .context = {{"error", ex.what()}},
        });
        return -1;
    }
    return synced;
}
#endif

#ifdef HAVE_MONGOC
int sync_mongo_columns_for_conn(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id,
    int daemon_round) {
    const MongoSource* source = find_mongo_source(cfg, conn_id);
    if (!source) {
        return 0;
    }
    if (!pipeline_defaults::kDdlSyncColumns) {
        return 0;
    }

    const std::string round_str = std::to_string(daemon_round);
    const char* vals[] = {conn_id.c_str(), round_str.c_str()};
    PGresult* res = PQexecParams(
        log_pg,
        R"(
        SELECT c.source_database, c.source_schema, c.source_table
        FROM cdc_catalog.catalog c
        WHERE c.conn_id = $1 AND c.db_engine = 'mongodb' AND c.active = true
          AND c.cdc_enabled = true
          AND (
            c.last_error IS NOT NULL
            OR (c.catalog_id % 20) = ($2::bigint % 20)
            OR EXISTS (
              SELECT 1 FROM cdc_catalog.apply_position ap
              WHERE ap.catalog_id = c.catalog_id
                AND ap.status = 'quarantined'::cdc_catalog.cdc_health_status
            )
          )
        )",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    if (!res || PQresultStatus(res) != PGRES_TUPLES_OK) {
        if (res) {
            PQclear(res);
        }
        return 0;
    }

    const std::size_t sample_limit =
        pipeline_defaults::kDdlSyncSampleSize;

    int synced = 0;
    try {
        MongoConn mongo(*source);
        PgConn lake_pg(cfg.datalake.conn_string());
        if (!lake_pg.raw) {
            PQclear(res);
            return 0;
        }

        for (int i = 0; i < PQntuples(res); ++i) {
            const std::string db = PQgetvalue(res, i, 0);
            const std::string schema = mongo_catalog_source_schema(db, PQgetvalue(res, i, 1));
            const std::string coll = PQgetvalue(res, i, 2);
            const std::string pg_schema = mongo_pg_schema_name(db);
            const std::string pg_table = mongo_pg_table_name(coll);

            mongoc_collection_t* collection = mongo.collection(db, coll);
            const auto ddl = sync_mongo_lake_columns_from_collection(
                lake_pg.raw, collection, pg_schema, pg_table, sample_limit, log_pg);
            mongoc_collection_destroy(collection);

            if (ddl.columns_added > 0 || ddl.columns_widened > 0) {
                synced += 1;
                log_write(log_pg, {
                    .level = LogLevel::Info,
                    .component = "cdc_kafka_mongo_ddl",
                    .message = "mongo ddl sync columns updated",
                    .batch_id = batch_id,
                    .conn_id = conn_id,
                    .source_schema = schema,
                    .source_table = coll,
                    .context = {
                        {"columns_added", ddl.columns_added},
                        {"columns_widened", ddl.columns_widened},
                    },
                });
            }
        }
        PQclear(res);
    } catch (...) {
        PQclear(res);
        throw;
    }
    return synced;
}
#endif

PreApplyCycleResult run_mssql_pre_apply(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id,
    int daemon_round) {
    PreApplyCycleResult result;
    result.payload = {
        {"batch_id", batch_id},
        {"conn_id", conn_id},
        {"db_engine", "mssql"},
        {"daemon_round", daemon_round},
        {"ddl_sync_mode", "incremental"},
    };

#ifdef HAVE_FREETDS
    const int ddl_synced =
        sync_mssql_columns_for_conn(cfg, log_pg, conn_id, batch_id, daemon_round);
    if (ddl_synced < 0) {
        result.errors += 1;
    } else if (ddl_synced > 0) {
        result.payload["ddl_sync"] = {{"tables", ddl_synced}};
    }
#endif
    return result;
}

PreApplyCycleResult run_mongo_pre_apply(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id,
    int daemon_round) {
    PreApplyCycleResult result;
    result.payload = {
        {"batch_id", batch_id},
        {"conn_id", conn_id},
        {"db_engine", "mongodb"},
        {"daemon_round", daemon_round},
        {"ddl_sync_mode", "incremental"},
    };

#ifdef HAVE_MONGOC
    try {
        const int ddl_synced =
            sync_mongo_columns_for_conn(cfg, log_pg, conn_id, batch_id, daemon_round);
        if (ddl_synced > 0) {
            result.payload["ddl_sync"] = {{"tables", ddl_synced}};
        }
    } catch (const std::exception& ex) {
        result.errors += 1;
        log_write(log_pg, {
            .level = LogLevel::Error,
            .component = "cdc_kafka_mongo_ddl",
            .message = "mongo pre-apply ddl sync failed",
            .batch_id = batch_id,
            .conn_id = conn_id,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
            .context = {{"error", ex.what()}},
        });
    }
#endif
    return result;
}

}  // namespace

int run_conn_capture_slice(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id) {
    const std::string db_engine = conn_engine(cfg, conn_id);

    const KafkaBootstrapResolved kafka = resolve_kafka_bootstrap();
    log_write(log_pg, {
        .level = LogLevel::Info,
        .component = "cdc_kafka_daemon",
        .message = "conn capture started",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {
            {"db_engine", db_engine},
            {"kafka_bootstrap", kafka.bootstrap},
            {"kafka_bootstrap_source", kafka.source},
            {"topic_prefix", topic_prefix_for_conn(conn_id)},
        },
    });

    const int workers = std::max(1, cfg.cdc.capture_worker_count);
    int errors = 0;
    auto run_one = [&](PGconn* pg, int worker_id) -> int {
        try {
            if (db_engine == "mssql") {
                return run_mssql_kafka_capture_slice(cfg, pg, conn_id, batch_id, worker_id, workers)
                    .errors;
            }
            if (db_engine == "mongodb") {
                return run_mongo_kafka_capture_slice(cfg, pg, conn_id, batch_id, worker_id, workers)
                    .errors;
            }
            return run_mariadb_kafka_capture_slice(cfg, pg, conn_id, batch_id, worker_id, workers)
                .errors;
        } catch (const std::exception& ex) {
            mark_capture_position_failed(pg, conn_id, ex.what());
            log_write(pg, {
                .level = LogLevel::Error,
                .component = db_engine == "mssql" ? "cdc_kafka_mssql_capture"
                    : db_engine == "mongodb"      ? "cdc_kafka_mongo_capture"
                                                  : "cdc_kafka_capture",
                .message = db_engine + " capture slice failed",
                .batch_id = batch_id,
                .conn_id = conn_id,
                .source_schema = std::nullopt,
                .source_table = std::nullopt,
                .context = {{"error", ex.what()}, {"worker_id", worker_id}, {"worker_count", workers}},
            });
            return 1;
        }
    };
    if (workers <= 1) {
        errors = run_one(log_pg, 0);
    } else {
        std::vector<std::thread> threads;
        std::mutex err_mu;
        threads.reserve(static_cast<std::size_t>(workers));
        for (int w = 0; w < workers; ++w) {
            threads.emplace_back([&, w]() {
                PgConn worker_pg(cfg.datasync.conn_string());
                const int rc = worker_pg.raw ? run_one(worker_pg.raw, w) : 1;
                if (rc != 0) {
                    std::lock_guard<std::mutex> lock(err_mu);
                    errors += rc;
                }
            });
        }
        for (auto& t : threads) {
            t.join();
        }
    }

    log_write(log_pg, {
        .level = errors ? LogLevel::Warning : LogLevel::Info,
        .component = "cdc_kafka_daemon",
        .message = errors ? "conn capture completed with errors" : "conn capture completed",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {{"db_engine", db_engine}, {"errors", errors}},
    });
    return errors;
}

PreApplyCycleResult run_pre_apply_cycle(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id,
    int daemon_round) {
    const auto cycle_start = std::chrono::steady_clock::now();
    const std::string db_engine = conn_engine(cfg, conn_id);

    log_write(log_pg, {
        .level = LogLevel::Info,
        .component = "cdc_kafka_daemon",
        .message = "pre-apply cycle started",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {
            {"db_engine", db_engine},
            {"phase", "pre_apply"},
            {"daemon_round", daemon_round},
            {"ddl_sync_mode", "incremental"},
        },
    });

    PreApplyCycleResult result;
    if (db_engine == "mssql") {
        result = run_mssql_pre_apply(cfg, log_pg, conn_id, batch_id, daemon_round);
    } else if (db_engine == "mongodb") {
        result = run_mongo_pre_apply(cfg, log_pg, conn_id, batch_id, daemon_round);
    } else {
        result = run_mariadb_pre_apply(cfg, log_pg, conn_id, batch_id, daemon_round);
    }

    result.payload["duration_ms"] = std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::steady_clock::now() - cycle_start)
                                        .count();

    log_write(log_pg, {
        .level = result.errors > 0 ? LogLevel::Warning : LogLevel::Info,
        .component = "cdc_kafka_daemon",
        .message = result.errors > 0 ? "pre-apply cycle completed with errors" : "pre-apply cycle completed",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = result.payload,
    });
    return result;
}
