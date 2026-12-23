#include "catalog_sync.hpp"
#include "capture_common.hpp"
#include "cdc_daemon.hpp"
#include "config.hpp"
#include "connection_test.hpp"
#include "connections.hpp"
#include "daemon_full_load.hpp"
#include "kafka_apply.hpp"
#include "lake_analyze.hpp"
#include "mariadb_ddl_sync.hpp"
#include "mssql_ddl_sync.hpp"
#include "mariadb_full_load.hpp"
#include "mariadb_kafka_capture.hpp"
#include "mongo_kafka_capture.hpp"
#include "mssql_full_load.hpp"
#include "mssql_kafka_capture.hpp"
#include "mongo_full_load.hpp"
#include "obs_log.hpp"
#include "pg_conn.hpp"
#include "pipeline_defaults.hpp"
#include "retention_maintenance.hpp"
#include "schema_migrate.hpp"
#include "snapshot_signal.hpp"
#include "type_coercion.hpp"

#ifdef HAVE_MONGOC
#include "mongo_conn.hpp"
#endif

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <nlohmann/json.hpp>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace {

void emit_or_stderr(PGconn* pg, const LogEvent& event) {
    if (!log_write(pg, event)) {
        std::cerr << "[log_write failed] " << event.message << '\n';
    }
}

int run_discover(const AppConfig& cfg, PGconn* log_pg, const std::string& batch_id) {
    emit_or_stderr(log_pg, {
        .level = LogLevel::Info,
        .component = "catalog",
        .message = "discover started",
        .batch_id = batch_id,
        .conn_id = std::nullopt,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {{"mariadb_sources", cfg.mariadb_sources.size()},
                     {"mssql_sources", cfg.mssql_sources.size()},
                     {"mongo_sources", cfg.mongo_sources.size()}},
    });

    if (cfg.mariadb_sources.empty() && cfg.mssql_sources.empty() && cfg.mongo_sources.empty()) {
        emit_or_stderr(log_pg, {
            .level = LogLevel::Warning,
            .component = "catalog",
            .message = "discover skipped: no active connections",
            .batch_id = batch_id,
            .conn_id = std::nullopt,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
        });
        return 0;
    }

    int failures = sync_all_catalogs(cfg, log_pg, batch_id);

    int total = 0;
    int active = 0;
    try {
        fetch_catalog_headline_counts(cfg, total, active);
    } catch (const std::exception& ex) {
        failures += 1;
        emit_or_stderr(log_pg, {
            .level = LogLevel::Error,
            .component = "catalog",
            .message = "discover count query failed",
            .batch_id = batch_id,
            .conn_id = std::nullopt,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
            .context = {{"error", ex.what()}},
        });
    }

    if (failures == 0) {
        emit_or_stderr(log_pg, {
            .level = LogLevel::Info,
            .component = "catalog",
            .message = "discover completed",
            .batch_id = batch_id,
            .conn_id = std::nullopt,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
            .context = {{"catalog_total", total}, {"catalog_active", active}, {"failures", 0}},
        });
        return 0;
    }

    emit_or_stderr(log_pg, {
        .level = LogLevel::Warning,
        .component = "catalog",
        .message = "discover completed with errors",
        .batch_id = batch_id,
        .conn_id = std::nullopt,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {{"catalog_total", total}, {"catalog_active", active}, {"failures", failures}},
    });
    return 1;
}

int run_full_load(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& batch_id,
    const std::optional<std::string>& conn_id,
    bool skip_onboard = false) {
    if (conn_id && !conn_id->empty()) {
        const int rc = run_conn_full_load(cfg, log_pg, batch_id, *conn_id);
        if (rc == 0 && !skip_onboard) {
            if (!onboard_conn_after_full_load(cfg, log_pg, *conn_id, conn_engine(cfg, *conn_id), batch_id)) {
                return 1;
            }
        }
        return rc;
    }

    const auto mariadb_stats = run_mariadb_full_load(cfg, log_pg, batch_id);
    const auto mssql_stats = run_mssql_full_load(cfg, log_pg, batch_id);
    const auto mongo_stats = run_mongo_full_load(cfg, log_pg, batch_id);
    if (full_load_process_exit_code(mariadb_stats) != 0 || full_load_process_exit_code(mssql_stats) != 0 ||
        full_load_process_exit_code(mongo_stats) != 0) {
        return 1;
    }
    if (!skip_onboard) {
        std::set<std::string> affected_conn_ids = mariadb_stats.conn_ids;
        affected_conn_ids.insert(mssql_stats.conn_ids.begin(), mssql_stats.conn_ids.end());
        affected_conn_ids.insert(mongo_stats.conn_ids.begin(), mongo_stats.conn_ids.end());
        for (const auto& cid : affected_conn_ids) {
            if (!onboard_conn_after_full_load(cfg, log_pg, cid, conn_engine(cfg, cid), batch_id)) {
                return 1;
            }
        }
    }
    return 0;
}

int run_ddl_sync(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::optional<std::string>& schema,
    const std::optional<std::string>& table) {
    const std::string engine = conn_engine(cfg, conn_id);
    if (engine == "mssql") {
        return run_mssql_ddl_sync_cli(cfg, log_pg, conn_id, schema, table);
    }
    return run_mariadb_ddl_sync_cli(cfg, log_pg, conn_id, schema, table);
}

int run_capture_cli(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    int worker_id,
    int worker_count) {
    const std::string batch_id = make_batch_id();
    const std::string engine = conn_engine(cfg, conn_id);
    nlohmann::json out = {{"batch_id", batch_id}, {"conn_id", conn_id}, {"db_engine", engine}};

    if (engine == "mssql") {
        const auto stats =
            run_mssql_kafka_capture_slice(cfg, log_pg, conn_id, batch_id, worker_id, worker_count);
        out["events_published"] = stats.events_published;
        out["errors"] = stats.errors;
        out["tables"] = stats.tables;
        out["duration_ms"] = stats.duration_ms;
        std::cout << out.dump() << '\n';
        return stats.errors > 0 ? 1 : 0;
    }
    if (engine == "mongodb") {
        const auto stats =
            run_mongo_kafka_capture_slice(cfg, log_pg, conn_id, batch_id, worker_id, worker_count);
        out["events_published"] = stats.events_published;
        out["errors"] = stats.errors;
        out["collections"] = stats.collections;
        out["duration_ms"] = stats.duration_ms;
        std::cout << out.dump() << '\n';
        return stats.errors > 0 ? 1 : 0;
    }

    const auto stats =
        run_mariadb_kafka_capture_slice(cfg, log_pg, conn_id, batch_id, worker_id, worker_count);
    out["events_published"] = stats.events_published;
    out["errors"] = stats.errors;
    out["duration_ms"] = stats.duration_ms;
    out["binlog_file"] = stats.binlog_file;
    out["binlog_position"] = stats.binlog_position;
    std::cout << out.dump() << '\n';
    return stats.errors > 0 ? 1 : 0;
}

void print_usage(const char* prog) {
    std::cerr << "Usage:\n"
              << "  " << prog << " discover\n"
              << "  " << prog << " full-load [--conn-id ID] [--skip-onboard]\n"
              << "  " << prog << " onboard-pending [--conn-id ID]\n"
              << "  " << prog << " ddl-sync --conn-id ID [--schema S] [--table T]\n"
              << "  " << prog << " kafka-apply --conn-id ID\n"
              << "  " << prog << " unquarantine --conn-id ID --schema S --table T\n"
              << "  " << prog << " capture --conn-id ID\n"
              << "  " << prog << " test-connection [--conn-id ID]\n"
              << "  " << prog << " coercion-audit [--conn-id ID] [--apply]\n"
              << "  " << prog << " catalog-schema-only\n"
              << "  " << prog << " lake-schema-only\n"
              << "  " << prog << " snapshot-signal --action ACTION [--conn-id ID] [--catalog-id N]\n"
              << "      ACTION: execute_incremental|execute_blocking|pause|resume|stop\n"
              << "  " << prog << " daemon [--once]\n"
              << "  " << prog << " [--config PATH] <command> ...\n"
              << "  PG: config.json at project root (datasync + datalake)\n"
              << "  Sources: cdc_catalog.connections (alias = conn_id)\n";
}

}  // namespace

int main(int argc, char** argv) {
    std::string command;
    std::string conn_id;
    std::optional<std::string> source_schema;
    std::optional<std::string> source_table;
    std::optional<std::string> signal_action;
    std::optional<long long> catalog_id_opt;
    bool once = false;
    bool skip_onboard = false;
    bool apply_flags = false;
    std::string config_path;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--conn-id" && i + 1 < argc) {
            conn_id = argv[++i];
        } else if (arg == "--schema" && i + 1 < argc) {
            source_schema = argv[++i];
        } else if (arg == "--table" && i + 1 < argc) {
            source_table = argv[++i];
        } else if (arg == "--action" && i + 1 < argc) {
            signal_action = argv[++i];
        } else if (arg == "--catalog-id" && i + 1 < argc) {
            catalog_id_opt = std::atoll(argv[++i]);
        } else if (arg == "--once") {
            once = true;
        } else if (arg == "--skip-onboard") {
            skip_onboard = true;
        } else if (arg == "--apply") {
            apply_flags = true;
        } else if (arg == "--config" && i + 1 < argc) {
            config_path = argv[++i];
        } else if (arg == "-h" || arg == "--help") {
            print_usage(argv[0]);
            return 0;
        } else if (command.empty()) {
            command = arg;
        } else {
            std::cerr << "unknown argument: " << arg << '\n';
            print_usage(argv[0]);
            return 2;
        }
    }

    if (command != "discover" && command != "full-load" && command != "ddl-sync" &&
        command != "kafka-apply" && command != "unquarantine" && command != "capture" &&
        command != "daemon" && command != "onboard-pending" &&
        command != "lake-schema-only" && command != "coercion-audit" &&
        command != "test-connection" && command != "catalog-schema-only" &&
        command != "snapshot-signal") {
        print_usage(argv[0]);
        return 2;
    }

    if ((command == "kafka-apply" || command == "ddl-sync" || command == "capture" ||
         command == "unquarantine") &&
        conn_id.empty()) {
        std::cerr << command << " requires --conn-id\n";
        print_usage(argv[0]);
        return 2;
    }
    if (command == "unquarantine" && (!source_schema || !source_table)) {
        std::cerr << "unquarantine requires --schema and --table\n";
        print_usage(argv[0]);
        return 2;
    }

    try {
#ifdef HAVE_MONGOC
        struct MongoLibraryShutdown {
            ~MongoLibraryShutdown() { mongo_library_cleanup(); }
        } mongo_shutdown;
#endif
        AppConfig cfg = config_path.empty() ? load_config_auto(argv[0]) : load_config(config_path);
        lake_analyze_set_enabled(cfg.cdc.lake_analyze);

        if (command == "lake-schema-only") {
            PgConn lake_pg(cfg.datalake.conn_string());
            ensure_lake_schema(lake_pg.raw);
            return 0;
        }

        if (command == "catalog-schema-only") {
            PgConn log_pg(cfg.datasync.conn_string());
            ensure_cdc_catalog_schema(log_pg.raw);
            return 0;
        }

        if (command == "snapshot-signal") {
            if (!signal_action) {
                std::cerr << "snapshot-signal requires --action\n";
                print_usage(argv[0]);
                return 2;
            }
            auto action = snapshot_signal::action_from_string(*signal_action);
            if (!action) {
                std::cerr << "invalid --action: " << *signal_action << '\n';
                return 2;
            }
            PgConn log_pg(cfg.datasync.conn_string());
            ensure_cdc_catalog_schema(log_pg.raw);
            nlohmann::json payload = nlohmann::json::object();
            const long long sid = snapshot_signal::enqueue(
                log_pg.raw,
                *action,
                conn_id.empty() ? std::nullopt : std::optional(conn_id),
                catalog_id_opt,
                payload);
            // Kick an incremental/blocking load by arming needs_full_load + snapshot_kind.
            if (*action == snapshot_signal::Action::ExecuteIncremental ||
                *action == snapshot_signal::Action::ExecuteBlocking) {
                if (catalog_id_opt) {
                    const std::string cid = std::to_string(*catalog_id_opt);
                    const char* mode =
                        (*action == snapshot_signal::Action::ExecuteIncremental) ? "incremental"
                                                                                 : "when_needed";
                    const char* vals[] = {cid.c_str(), mode};
                    pg_exec_params_simple(
                        log_pg.raw,
                        "UPDATE cdc_catalog.catalog SET"
                        " needs_full_load = true,"
                        " snapshot_mode = CASE WHEN $2 = 'incremental' THEN 'incremental' ELSE snapshot_mode END,"
                        " engine_meta = COALESCE(engine_meta,'{}'::jsonb) || jsonb_build_object('snapshot_kind','incremental'),"
                        " capture_during_full_load = true,"
                        " status = 'pending',"
                        " updated_at = now()"
                        " WHERE catalog_id = $1::bigint",
                        2,
                        vals);
                } else if (!conn_id.empty()) {
                    const char* vals[] = {conn_id.c_str()};
                    pg_exec_params_simple(
                        log_pg.raw,
                        "UPDATE cdc_catalog.catalog SET"
                        " needs_full_load = true,"
                        " snapshot_mode = 'incremental',"
                        " engine_meta = COALESCE(engine_meta,'{}'::jsonb) || jsonb_build_object('snapshot_kind','incremental'),"
                        " capture_during_full_load = true,"
                        " status = 'pending',"
                        " updated_at = now()"
                        " WHERE conn_id = $1 AND active = true AND has_pk = true",
                        1,
                        vals);
                }
                snapshot_signal::set_status(log_pg.raw, sid, snapshot_signal::Status::Running);
            }
            nlohmann::json out{
                {"command", "snapshot-signal"},
                {"signal_id", sid},
                {"action", *signal_action},
                {"conn_id", conn_id},
                {"catalog_id", catalog_id_opt ? nlohmann::json(*catalog_id_opt) : nullptr},
            };
            std::cout << out.dump() << '\n';
            return 0;
        }

        const std::string batch_id = make_batch_id();
        PgConn log_pg(cfg.datasync.conn_string());
        ensure_cdc_catalog_schema(log_pg.raw);
        reload_connections(log_pg.raw, cfg);

        if (command == "discover") {
            return run_discover(cfg, log_pg.raw, batch_id);
        }
        if (command == "full-load") {
            return run_full_load(
                cfg,
                log_pg.raw,
                batch_id,
                conn_id.empty() ? std::nullopt : std::optional(conn_id),
                skip_onboard);
        }
        if (command == "onboard-pending") {
            return run_onboard_pending(
                cfg,
                log_pg.raw,
                batch_id,
                conn_id.empty() ? std::nullopt : std::optional(conn_id));
        }
        if (command == "ddl-sync") {
            return run_ddl_sync(cfg, log_pg.raw, conn_id, source_schema, source_table);
        }
        if (command == "unquarantine") {
            const bool ok = unquarantine_apply_position_by_source(
                log_pg.raw, conn_id, *source_schema, *source_table);
            nlohmann::json out{
                {"command", "unquarantine"},
                {"conn_id", conn_id},
                {"source_schema", *source_schema},
                {"source_table", *source_table},
                {"ok", ok},
                {"kafka_replay_requested", ok},
            };
            std::cout << out.dump() << '\n';
            return ok ? 0 : 1;
        }
        if (command == "kafka-apply") {
            int failures = 0;
            auto run_pool = [&](int workers) {
                if (workers <= 1) {
                    PgConn lake_pg(cfg.datalake.conn_string());
                    if (!lake_pg.raw
                        || run_kafka_apply_native_cli(cfg, log_pg.raw, lake_pg.raw, conn_id, 0, 1) != 0) {
                        failures += 1;
                    }
                    return;
                }
                std::vector<std::thread> threads;
                std::atomic<int> pool_failures{0};
                threads.reserve(static_cast<std::size_t>(workers));
                for (int worker_id = 0; worker_id < workers; ++worker_id) {
                    threads.emplace_back([&, worker_id]() {
                        PgConn worker_pg(cfg.datasync.conn_string());
                        PgConn lake_pg(cfg.datalake.conn_string());
                        if (!worker_pg.raw || !lake_pg.raw) {
                            pool_failures.fetch_add(1);
                            return;
                        }
                        if (run_kafka_apply_native_cli(
                                cfg, worker_pg.raw, lake_pg.raw, conn_id, worker_id, workers) != 0) {
                            pool_failures.fetch_add(1);
                        }
                    });
                }
                for (auto& thread : threads) {
                    thread.join();
                }
                failures += pool_failures.load();
            };
            run_pool(kApplyWorkerCount);
            return failures > 0 ? 1 : 0;
        }
        if (command == "capture") {
            return run_capture_cli(
                cfg, log_pg.raw, conn_id, 0, std::max(1, cfg.cdc.capture_worker_count));
        }
        if (command == "test-connection") {
            return run_test_connection_cli(
                cfg,
                log_pg.raw,
                batch_id,
                conn_id.empty() ? std::nullopt : std::optional(conn_id));
        }
        if (command == "coercion-audit") {
            PgConn lake_pg(cfg.datalake.conn_string());
            return run_coercion_audit_cli(
                cfg,
                log_pg.raw,
                lake_pg.raw,
                conn_id.empty() ? std::nullopt : std::optional(conn_id),
                apply_flags);
        }
        if (command == "daemon") {
            // Container entrypoint already runs lake-schema-only. Reapply here so
            // `DataSync daemon` still replaces lake helpers when the binary is started directly.
            PgConn lake_pg(cfg.datalake.conn_string());
            ensure_lake_schema(lake_pg.raw);
            return run_cdc_daemon(cfg, log_pg.raw, once);
        }
        print_usage(argv[0]);
        return 2;
    } catch (const std::exception& ex) {
        std::cerr << "fatal: " << ex.what() << '\n';
        return 1;
    }
}
