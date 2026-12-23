#include "mariadb_full_load.hpp"

#include "capture_common.hpp"
#include "column_policy.hpp"
#include "full_load_checkpoint.hpp"
#include "full_load_common.hpp"
#include "lake_analyze.hpp"
#include "lake_apply_index.hpp"
#include "mariadb_binlog.hpp"
#include "mariadb_conn.hpp"
#include "mariadb_copy_format.hpp"
#include "mariadb_ddl_sync.hpp"
#include "mariadb_datetime.hpp"
#include "mariadb_preflight.hpp"
#include "mariadb_schema.hpp"
#include "mariadb_signal.hpp"
#include "obs_log.hpp"
#include "pg_conn.hpp"
#include "pipeline_defaults.hpp"
#include "snapshot_signal.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <functional>
#include <iomanip>
#include <map>
#include <mutex>
#include <optional>
#include <queue>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <vector>

namespace {

struct InvalidPkSkipStats {
    long long count{0};
    nlohmann::json samples{nlohmann::json::array()};

    void merge(const InvalidPkSkipStats& other) {
        count += other.count;
        for (const auto& sample : other.samples) {
            if (samples.size() >= 5) {
                break;
            }
            samples.push_back(sample);
        }
    }
};

struct CatalogTableRow {
    long long catalog_id{0};
    std::string conn_id;
    std::string source_schema;
    std::string source_table;
    bool has_pk{false};
    std::string pk_columns;
    std::string snapshot_mode{"when_needed"};
    nlohmann::json engine_meta = nlohmann::json::object();

    bool wants_incremental() const {
        if (snapshot_mode == "incremental") {
            return true;
        }
        if (engine_meta.is_object()) {
            const auto kind = engine_meta.value("snapshot_kind", "");
            if (kind == "incremental") {
                return true;
            }
        }
        return false;
    }
};

void merge_incremental_staging_batch(
    PGconn* pg,
    const std::string& schema,
    const std::string& table,
    const std::string& staging,
    const std::vector<std::string>& pk_cols,
    const std::vector<std::string>& all_copy_cols) {
    const std::string fq = pg_ident(schema) + "." + pg_ident(table);
    const std::string stg = pg_ident(staging);
    std::ostringstream join_on;
    for (std::size_t i = 0; i < pk_cols.size(); ++i) {
        if (i) {
            join_on << " AND ";
        }
        join_on << "t." << pg_ident(pk_cols[i]) << " = s." << pg_ident(pk_cols[i]);
    }
    pg_exec(pg, "DELETE FROM " + fq + " t USING " + stg + " s WHERE " + join_on.str());
    std::ostringstream cols;
    for (std::size_t i = 0; i < all_copy_cols.size(); ++i) {
        if (i) {
            cols << ", ";
        }
        cols << pg_ident(all_copy_cols[i]);
    }
    pg_exec(
        pg,
        "INSERT INTO " + fq + " (" + cols.str() + ") SELECT " + cols.str() + " FROM " + stg);
    pg_exec(pg, "TRUNCATE " + stg);
}

void log_fl(
    PGconn* log_pg,
    std::mutex* log_mtx,
    LogLevel level,
    const std::string& batch_id,
    const std::string& message,
    const nlohmann::json& context,
    const std::string& conn_id = {},
    const std::string& schema = {},
    const std::string& table = {}) {
    full_load::log(log_pg, log_mtx, "mariadb_load", level, batch_id, message, context, conn_id, schema, table);
}

using full_load::csv_escape;
using full_load::elapsed_ms;
using full_load::utc_now_date;
using full_load::utc_now_ts;
using full_load::acquire_full_load_table_lock;
using full_load::lake_table_row_count;
using full_load::release_full_load_table_lock;

std::string format_pk_row_sample(
    MYSQL_ROW row,
    const std::vector<std::string>& pk_cols,
    const std::vector<std::size_t>& pk_indices) {
    std::ostringstream oss;
    for (std::size_t i = 0; i < pk_cols.size(); ++i) {
        if (i) {
            oss << ", ";
        }
        const std::size_t idx = pk_indices[i];
        oss << pk_cols[i] << '=';
        if (!row[idx]) {
            oss << "NULL";
        } else {
            oss << row[idx];
        }
    }
    return oss.str();
}

void advance_keyset_pk_values(MYSQL_ROW row, const std::vector<std::size_t>& pk_indices, std::vector<std::string>& out) {
    out.clear();
    for (const std::size_t idx : pk_indices) {
        out.push_back(row[idx] ? row[idx] : "");
    }
}

std::string sql_quote(const std::string& value) {
    std::string out = "'";
    for (char c : value) {
        out += (c == '\'') ? "''" : std::string(1, c);
    }
    out += "'";
    return out;
}

void apply_catalog_pk_columns(std::vector<MariaDbColumn>& cols, const std::vector<std::string>& pk_cols) {
    if (pk_cols.empty()) {
        return;
    }
    for (auto& col : cols) {
        for (const auto& pk : pk_cols) {
            if (col.name == pk) {
                col.is_pk = true;
                break;
            }
        }
    }
}

struct PkBounds {
    long long min_v{0};
    long long max_v{0};
};

bool is_integer_pk_type(const MariaDbColumn& col) {
    std::string lower = col.mysql_type;
    std::transform(lower.begin(), lower.end(), lower.begin(), [](unsigned char c) { return std::tolower(c); });
    if (lower.find("decimal") != std::string::npos || lower.find("numeric") != std::string::npos ||
        lower.find("float") != std::string::npos || lower.find("double") != std::string::npos) {
        return false;
    }
    return lower.find("int") != std::string::npos;
}

MariaDbRetryOptions mariadb_retry_options() {
    MariaDbRetryOptions opts;
    opts.max_attempts = pipeline_defaults::kMariadbReconnectMaxAttempts;
    opts.base_ms = std::max(100, pipeline_defaults::kMariadbReconnectBaseMs);
    opts.max_ms = std::max(opts.base_ms, pipeline_defaults::kMariadbReconnectMaxMs);
    return opts;
}

std::optional<PkBounds> fetch_integer_pk_bounds(
    MariaDbConn& conn,
    const CatalogTableRow& target,
    const std::string& pk_col,
    const MariaDbRetryOptions& retry) {
    std::ostringstream sql;
    sql << "SELECT MIN(`" << pk_col << "`), MAX(`" << pk_col << "`) FROM `" << target.source_schema << "`.`"
        << target.source_table << "`";
    MYSQL_RES* res = mariadb_mysql_query_store_retry(conn, sql.str(), retry);
    if (!res) {
        return std::nullopt;
    }
    MYSQL_ROW row = mysql_fetch_row(res);
    if (!row || !row[0] || !row[1]) {
        mysql_free_result(res);
        return std::nullopt;
    }
    const std::string min_text = row[0];
    const std::string max_text = row[1];
    mysql_free_result(res);
    PkBounds bounds;
    try {
        bounds.min_v = std::stoll(min_text);
        bounds.max_v = std::stoll(max_text);
    } catch (...) {
        return std::nullopt;
    }
    return bounds;
}

std::string pk_sql_literal(const MariaDbColumn* col_def, const std::string& value) {
    if (col_def && is_integer_pk_type(*col_def)) {
        return value;
    }
    return sql_quote(value);
}

std::string mariadb_ident(const std::string& name) {
    return "`" + name + "`";
}

/** Quotes each PK value according to the column type it belongs to. */
full_load::LiteralQuoter mariadb_literal_quoter(
    const std::vector<std::string>& pk_cols,
    const std::vector<MariaDbColumn>& cols) {
    return [&pk_cols, &cols](std::size_t idx, const std::string& value) -> std::string {
        const MariaDbColumn* def = nullptr;
        if (idx < pk_cols.size()) {
            for (const auto& col : cols) {
                if (col.name == pk_cols[idx]) {
                    def = &col;
                    break;
                }
            }
        }
        return pk_sql_literal(def, value);
    };
}

std::string mariadb_keyset_clause(
    const std::vector<std::string>& pk_cols,
    const std::vector<std::string>& last_pk_values,
    const std::vector<MariaDbColumn>& cols) {
    if (last_pk_values.empty()) {
        return {};
    }
    const std::string clause = full_load::lexicographic_tuple_clause(
        pk_cols,
        last_pk_values,
        full_load::TupleOp::Gt,
        mariadb_ident,
        mariadb_literal_quoter(pk_cols, cols));
    return clause.empty() ? std::string() : " AND " + clause;
}

/** Equal-width split of an integer PK; keeps the cheap single-query path for serial keys. */
std::vector<full_load::PkSlice> integer_pk_slices(const PkBounds& bounds, int workers) {
    std::vector<full_load::PkSlice> slices;
    if (workers <= 1 || bounds.min_v >= bounds.max_v) {
        slices.emplace_back();
        return slices;
    }
    const unsigned long long total = static_cast<unsigned long long>(bounds.max_v) -
                                     static_cast<unsigned long long>(bounds.min_v) + 1ULL;
    const unsigned long long span =
        (total + static_cast<unsigned long long>(workers) - 1ULL) / static_cast<unsigned long long>(workers);

    std::vector<std::vector<std::string>> boundaries;
    for (int w = 1; w < workers; ++w) {
        const unsigned long long edge =
            static_cast<unsigned long long>(bounds.min_v) + static_cast<unsigned long long>(w) * span;
        if (edge > static_cast<unsigned long long>(bounds.max_v)) {
            break;
        }
        boundaries.push_back({std::to_string(edge)});
    }
    return full_load::slices_from_boundaries(boundaries);
}

/**
 * Reads the PK tuples sitting at even row offsets along the PK index.
 * Works for any key shape, which is what composite and non-integer PKs need; returns a
 * single unbounded slice when a boundary cannot be read.
 */
std::vector<full_load::PkSlice> sample_pk_slices(
    MariaDbConn& conn,
    const CatalogTableRow& target,
    const std::vector<std::string>& pk_cols,
    long long source_rows,
    int workers,
    const MariaDbRetryOptions& retry) {
    std::ostringstream order_by;
    for (std::size_t i = 0; i < pk_cols.size(); ++i) {
        if (i) {
            order_by << ", ";
        }
        order_by << mariadb_ident(pk_cols[i]);
    }
    std::ostringstream select_pk;
    for (std::size_t i = 0; i < pk_cols.size(); ++i) {
        if (i) {
            select_pk << ", ";
        }
        select_pk << mariadb_ident(pk_cols[i]);
    }

    std::vector<std::vector<std::string>> boundaries;
    for (long long offset : full_load::slice_boundary_offsets(source_rows, workers)) {
        std::ostringstream sql;
        sql << "SELECT " << select_pk.str() << " FROM " << mariadb_ident(target.source_schema) << "."
            << mariadb_ident(target.source_table) << " ORDER BY " << order_by.str() << " LIMIT 1 OFFSET "
            << offset;
        MYSQL_RES* res = mariadb_mysql_query_store_retry(conn, sql.str(), retry);
        if (!res) {
            return {full_load::PkSlice{}};
        }
        MYSQL_ROW row = mysql_fetch_row(res);
        std::vector<std::string> boundary;
        bool complete = row != nullptr;
        if (row) {
            for (std::size_t i = 0; i < pk_cols.size(); ++i) {
                if (!row[i]) {
                    complete = false;
                    break;
                }
                boundary.emplace_back(row[i]);
            }
        }
        mysql_free_result(res);
        if (!complete) {
            return {full_load::PkSlice{}};
        }
        boundaries.push_back(std::move(boundary));
    }
    return full_load::slices_from_boundaries(boundaries);
}

long long fetch_mariadb_row_count(
    MariaDbConn& conn,
    const std::string& schema,
    const std::string& table,
    const MariaDbRetryOptions& retry) {
    const std::string query =
        "SELECT COUNT(*) FROM `" + schema + "`.`" + table + "`";
    MYSQL_RES* res = mariadb_mysql_query_store_retry(conn, query, retry);
    if (!res) {
        return -1;
    }
    MYSQL_ROW row = mysql_fetch_row(res);
    long long count = -1;
    if (row && row[0]) {
        count = std::atoll(row[0]);
    }
    mysql_free_result(res);
    return count;
}

long long copy_rows_keyset(
    MariaDbConn& conn,
    PgConn& lake_pg,
    const CatalogTableRow& target,
    const std::vector<MariaDbColumn>& cols,
    const std::vector<std::string>& pk_cols,
    std::size_t batch_size,
    int source_sleep_ms,
    const std::string& snapshot_id,
    const MariaDbRetryOptions& retry,
    const full_load::PkSlice& pk_slice = {},
    InvalidPkSkipStats* skip_stats = nullptr,
    full_load::CopyCheckpointContext* checkpoint_ctx = nullptr,
    bool incremental = false,
    PGconn* signal_pg = nullptr) {
    const std::string load_ts = utc_now_ts();
    const std::string load_date = utc_now_date();

    std::vector<std::size_t> pk_indices;
    for (const auto& pk : pk_cols) {
        for (std::size_t i = 0; i < cols.size(); ++i) {
            if (cols[i].name == pk) {
                pk_indices.push_back(i);
                break;
            }
        }
    }

    std::ostringstream select_cols;
    for (std::size_t i = 0; i < cols.size(); ++i) {
        if (i) {
            select_cols << ", ";
        }
        select_cols << "`" << cols[i].name << "`";
    }

    std::ostringstream copy_cols;
    for (const auto& c : cols) {
        copy_cols << pg_ident(c.name) << ", ";
    }
    copy_cols << pg_ident("_dl_load_timestamp") << ", " << pg_ident("_dl_load_date") << ", "
              << pg_ident("_dl_source_system") << ", " << pg_ident("_dl_snapshot_id");

    const std::string fq = pg_ident(target.source_schema) + "." + pg_ident(target.source_table);
    const std::string staging_name = "cdc_incr_stg_" + std::to_string(target.catalog_id);
    std::string copy_target = fq;
    std::vector<std::string> all_copy_cols;
    for (const auto& c : cols) {
        all_copy_cols.push_back(c.name);
    }
    all_copy_cols.push_back("_dl_load_timestamp");
    all_copy_cols.push_back("_dl_load_date");
    all_copy_cols.push_back("_dl_source_system");
    all_copy_cols.push_back("_dl_snapshot_id");

    if (incremental) {
        const std::string stg = pg_ident(staging_name);
        pg_exec(
            lake_pg.raw,
            "CREATE TEMP TABLE IF NOT EXISTS " + stg + " (LIKE " + fq + " INCLUDING DEFAULTS)");
        pg_exec(lake_pg.raw, "TRUNCATE " + stg);
        copy_target = stg;
    }
    const std::string copy_sql =
        "COPY " + copy_target + " (" + copy_cols.str() + ") FROM STDIN WITH (FORMAT csv)";

    const std::string slice_clause =
        full_load::slice_where_clause(pk_cols, pk_slice, mariadb_ident, mariadb_literal_quoter(pk_cols, cols));

    // T02/T03: filter + mask columns from engine_meta.
    const auto col_policy = column_policy::column_filter_from_meta(target.engine_meta);

    long long total_rows = 0;
    std::vector<std::string> last_pk_values;
    if (checkpoint_ctx && !checkpoint_ctx->initial_last_pk.empty()) {
        last_pk_values = checkpoint_ctx->initial_last_pk;
    }
    if (checkpoint_ctx) {
        full_load::adopt_lake_copy_position(*checkpoint_ctx, lake_pg.raw, last_pk_values);
    }

    const PgRetryOptions pg_retry{
        pipeline_defaults::kPgFullLoadReconnectMaxAttempts,
        pipeline_defaults::kPgFullLoadReconnectBaseMs,
        pipeline_defaults::kPgFullLoadReconnectMaxMs,
    };

    while (true) {
        if (g_shutdown.load()) {
            break;
        }
        if (signal_pg &&
            snapshot_signal::poll_cooperative_stop(signal_pg, target.conn_id, target.catalog_id)) {
            break;
        }
        std::ostringstream query;
        query << "SELECT " << select_cols.str() << " FROM `" << target.source_schema << "`.`" << target.source_table
              << "` WHERE 1=1";
        query << slice_clause;
        query << mariadb_keyset_clause(pk_cols, last_pk_values, cols);
        query << " ORDER BY ";
        for (std::size_t i = 0; i < pk_cols.size(); ++i) {
            if (i) {
                query << ", ";
            }
            query << "`" << pk_cols[i] << "`";
        }
        query << " LIMIT " << batch_size;

        MYSQL_RES* res = mariadb_mysql_query_store_retry(conn, query.str(), retry);
        if (!res) {
            break;
        }

        std::vector<std::string> batch_lines;
        MYSQL_ROW row;
        while ((row = mysql_fetch_row(res)) != nullptr) {
            unsigned long* lens = mysql_fetch_lengths(res);
            std::ostringstream line;
            bool row_ok = true;
            for (std::size_t i = 0; i < cols.size(); ++i) {
                if (i) {
                    line << ',';
                }
                if (!column_policy::column_allowed(col_policy, cols[i].name)) {
                    line << "\\N";
                    continue;
                }
                std::string cell;
                if (!mariadb_format_copy_cell(row[i], lens ? lens[i] : 0, cols[i], cell)) {
                    row_ok = false;
                    break;
                }
                // cell is already CSV-escaped; mask raw then re-escape when hashed.
                if (!col_policy.mask.empty() && col_policy.mask.count(cols[i].name)) {
                    const char* raw = row[i] ? row[i] : "";
                    const std::string masked =
                        column_policy::maybe_mask_value(col_policy, cols[i].name, raw);
                    cell = csv_escape(masked);
                }
                line << cell;
            }
            if (!row_ok) {
                if (skip_stats) {
                    skip_stats->count += 1;
                    if (skip_stats->samples.size() < 5) {
                        skip_stats->samples.push_back(format_pk_row_sample(row, pk_cols, pk_indices));
                    }
                }
                advance_keyset_pk_values(row, pk_indices, last_pk_values);
                continue;
            }
            line << ',' << csv_escape(load_ts) << ',' << csv_escape(load_date) << ",MariaDB,"
                 << csv_escape(snapshot_id);
            batch_lines.push_back(line.str());
            advance_keyset_pk_values(row, pk_indices, last_pk_values);
        }
        mysql_free_result(res);

        if (batch_lines.empty()) {
            break;
        }

        const long long rows_after_batch = total_rows + static_cast<long long>(batch_lines.size());
        std::function<void(PGconn*)> record_position;
        if (checkpoint_ctx) {
            record_position = [&](PGconn* txn_pg) {
                full_load::record_lake_copy_position(
                    txn_pg,
                    checkpoint_ctx->catalog_id,
                    checkpoint_ctx->worker_id,
                    checkpoint_ctx->batch_id,
                    last_pk_values,
                    checkpoint_ctx->rows_loaded_session_baseline + rows_after_batch);
            };
        }
        if (incremental) {
            std::function<void(PGconn*)> after = [&](PGconn* txn_pg) {
                merge_incremental_staging_batch(
                    txn_pg,
                    target.source_schema,
                    target.source_table,
                    staging_name,
                    pk_cols,
                    all_copy_cols);
                if (record_position) {
                    record_position(txn_pg);
                }
            };
            pg_copy_batch_with_retry(lake_pg, copy_sql, batch_lines, pg_retry, after);
        } else {
            pg_copy_batch_with_retry(lake_pg, copy_sql, batch_lines, pg_retry, record_position);
        }

        total_rows = rows_after_batch;
        if (checkpoint_ctx) {
            full_load::save_copy_batch_checkpoint(*checkpoint_ctx, last_pk_values, total_rows);
        }
        if (batch_lines.size() < batch_size) {
            break;
        }
        if (source_sleep_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(source_sleep_ms));
        }
    }

    return total_rows;
}

void mark_catalog_failed(
    PGconn* pg,
    long long catalog_id,
    const std::string& conn_id,
    const std::string& error);

long long copy_rows_parallel(
    const AppConfig& cfg,
    const MariaDbSource& source,
    PGconn* log_pg,
    std::mutex* log_mtx,
    PGconn* app_pg,
    MariaDbConn& conn,
    PgConn& lake_pg,
    const CatalogTableRow& target,
    const std::vector<MariaDbColumn>& cols,
    const std::vector<std::string>& pk_cols,
    std::size_t batch_size,
    int source_sleep_ms,
    int workers,
    const std::string& snapshot_id,
    const MariaDbRetryOptions& retry,
    InvalidPkSkipStats* skip_stats = nullptr,
    const std::vector<FullLoadCheckpoint>* resume_checkpoints = nullptr,
    std::optional<long long> source_rows = std::nullopt,
    bool incremental = false,
    PGconn* signal_pg = nullptr) {
    std::mutex checkpoint_mtx;
    auto checkpoint_for_worker = [&](int worker_id) -> full_load::CopyCheckpointContext {
        full_load::CopyCheckpointContext ctx;
        ctx.app_pg = app_pg;
        ctx.log_pg = log_pg;
        ctx.log_mtx = log_mtx;
        ctx.catalog_id = target.catalog_id;
        ctx.worker_id = worker_id;
        ctx.batch_id = snapshot_id;
        ctx.conn_id = target.conn_id;
        ctx.source_schema = target.source_schema;
        ctx.source_table = target.source_table;
        ctx.log_component = "mariadb_load";
        ctx.source_rows = source_rows;
        ctx.progress_log_interval = pipeline_defaults::kFullLoadCopyProgressLogInterval;
        ctx.checkpoint_mtx = &checkpoint_mtx;
        if (resume_checkpoints) {
            for (const auto& cp : *resume_checkpoints) {
                if (cp.worker_id == worker_id && cp.phase == FullLoadPhase::Copy) {
                    ctx.initial_last_pk = last_pk_from_json(cp.last_pk);
                    ctx.rows_loaded_session_baseline = cp.rows_loaded;
                    break;
                }
            }
        }
        return ctx;
    };

    // A resumed load reuses the persisted split: re-sampling a source that changed since
    // would move the boundaries and duplicate or skip rows.
    std::vector<full_load::PkSlice> slices;
    bool plan_persisted = false;
    if (resume_checkpoints) {
        slices = full_load::slice_plan_from_checkpoints(*resume_checkpoints);
        plan_persisted = !slices.empty();
    }

    std::string split_mode = "resumed_plan";
    if (slices.empty()) {
        const MariaDbColumn* pk_col_def = nullptr;
        if (pk_cols.size() == 1) {
            for (const auto& col : cols) {
                if (col.name == pk_cols[0]) {
                    pk_col_def = &col;
                    break;
                }
            }
        }
        const long long rows = source_rows.value_or(-1);
        if (workers <= 1 || pk_cols.empty()) {
            split_mode = "single_worker";
            slices.emplace_back();
        } else if (pk_col_def && is_integer_pk_type(*pk_col_def)) {
            // Serial keys keep the cheap path: one MIN/MAX query instead of sampling.
            const auto bounds = fetch_integer_pk_bounds(conn, target, pk_cols[0], retry);
            if (bounds) {
                split_mode = "integer_bounds";
                slices = integer_pk_slices(*bounds, workers);
            } else {
                split_mode = "single_worker_no_pk_bounds";
                slices.emplace_back();
            }
        } else if (rows >= pipeline_defaults::kFullLoadSliceSampleMinRows) {
            split_mode = "sampled_boundaries";
            slices = sample_pk_slices(conn, target, pk_cols, rows, workers, retry);
        } else {
            split_mode = rows < 0 ? "single_worker_unknown_row_count" : "single_worker_small_table";
            slices.emplace_back();
        }
    }
    if (slices.empty()) {
        slices.emplace_back();
    }

    const int worker_count = static_cast<int>(slices.size());
    if (!plan_persisted && worker_count > 1) {
        full_load::save_copy_slice_plan(app_pg, target.catalog_id, snapshot_id, slices, source_rows);
    }

    log_fl(
        log_pg,
        log_mtx,
        LogLevel::Info,
        snapshot_id,
        worker_count > 1 ? "parallel copy workers started" : "copy running on a single worker",
        {{"workers", worker_count},
         {"workers_requested", workers},
         {"split_mode", split_mode},
         {"pk_columns", static_cast<int>(pk_cols.size())},
         {"source_rows", source_rows.value_or(-1)}},
        target.conn_id,
        target.source_schema,
        target.source_table);

    auto fail_if_only_skips = [&](long long rows) {
        if (rows == 0 && skip_stats && skip_stats->count > 0) {
            throw std::runtime_error(
                "full load: all scanned rows skipped due to invalid primary key (count=" +
                std::to_string(skip_stats->count) + ")");
        }
    };

    std::atomic<bool> copy_done{false};
    std::thread watchdog([&]() {
        long long last_rows = -1;
        auto last_progress = std::chrono::steady_clock::now();
        while (!copy_done.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(15));
            if (copy_done.load()) {
                break;
            }
            const std::string cid = std::to_string(target.catalog_id);
            const char* vals[] = {cid.c_str()};
            PgConn watch_pg(cfg.datasync.conn_string());
            PGresult* res = PQexecParams(
                watch_pg.raw,
                "SELECT COALESCE(SUM(rows_loaded), 0)::bigint FROM cdc_catalog.full_load_checkpoint"
                " WHERE catalog_id = $1::bigint AND phase = 'copy'",
                1,
                nullptr,
                vals,
                nullptr,
                nullptr,
                0);
            long long rows = last_rows;
            if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
                rows = std::atoll(PQgetvalue(res, 0, 0));
            }
            if (res) {
                PQclear(res);
            }
            if (rows > last_rows) {
                last_rows = rows;
                last_progress = std::chrono::steady_clock::now();
                continue;
            }
            const auto idle = std::chrono::steady_clock::now() - last_progress;
            if (idle >= std::chrono::minutes(pipeline_defaults::kFullLoadCopyNoProgressMinutes)) {
                log_fl(
                    log_pg,
                    log_mtx,
                    LogLevel::Error,
                    snapshot_id,
                    "full-load copy stalled; exiting child",
                    {{"workers", worker_count},
                     {"checkpoint_rows", last_rows},
                     {"no_progress_minutes", pipeline_defaults::kFullLoadCopyNoProgressMinutes}},
                    target.conn_id,
                    target.source_schema,
                    target.source_table);
                mark_catalog_failed(
                    watch_pg.raw,
                    target.catalog_id,
                    target.conn_id,
                    "copy stalled: checkpoints stopped advancing");
                std::_Exit(1);
            }
        }
    });

    if (worker_count == 1) {
        auto ctx = checkpoint_for_worker(0);
        const long long rows = copy_rows_keyset(
            conn,
            lake_pg,
            target,
            cols,
            pk_cols,
            batch_size,
            source_sleep_ms,
            snapshot_id,
            retry,
            slices[0],
            skip_stats,
            &ctx,
            incremental,
            signal_pg);
        copy_done.store(true);
        if (watchdog.joinable()) {
            watchdog.join();
        }
        fail_if_only_skips(rows);
        return rows;
    }

    std::vector<long long> row_counts(static_cast<std::size_t>(worker_count), 0);
    std::vector<InvalidPkSkipStats> worker_skips(static_cast<std::size_t>(worker_count));
    std::vector<std::exception_ptr> errors(static_cast<std::size_t>(worker_count));
    std::vector<std::thread> threads;
    threads.reserve(static_cast<std::size_t>(worker_count));

    for (int w = 0; w < worker_count; ++w) {
        threads.emplace_back([&, w]() {
            try {
                MariaDbConn worker_db(source);
                PgConn worker_pg(cfg.datalake.conn_string());
                auto worker_ctx = checkpoint_for_worker(w);
                row_counts[static_cast<std::size_t>(w)] = copy_rows_keyset(
                    worker_db,
                    worker_pg,
                    target,
                    cols,
                    pk_cols,
                    batch_size,
                    source_sleep_ms,
                    snapshot_id,
                    retry,
                    slices[static_cast<std::size_t>(w)],
                    &worker_skips[static_cast<std::size_t>(w)],
                    &worker_ctx,
                    incremental,
                    signal_pg);
            } catch (...) {
                errors[static_cast<std::size_t>(w)] = std::current_exception();
            }
        });
    }

    for (auto& thread : threads) {
        thread.join();
    }
    copy_done.store(true);
    if (watchdog.joinable()) {
        watchdog.join();
    }

    long long total_rows = 0;
    for (long long n : row_counts) {
        total_rows += n;
    }
    // Merge skips before rethrowing so a failing worker does not hide why rows were dropped.
    if (skip_stats) {
        for (const auto& worker_skip : worker_skips) {
            skip_stats->merge(worker_skip);
        }
    }

    for (const auto& err : errors) {
        if (err) {
            std::rethrow_exception(err);
        }
    }

    // A slice can legitimately be empty, so this only fails when no worker copied anything.
    fail_if_only_skips(total_rows);
    return total_rows;
}

std::vector<CatalogTableRow> fetch_full_load_targets(PGconn* pg) {
    PGresult* res = PQexec(
        pg,
        R"(
        SELECT catalog_id, conn_id, source_schema, source_table, has_pk, COALESCE(pk_columns, ''),
               COALESCE(snapshot_mode, 'when_needed'), COALESCE(engine_meta::text, '{}')
        FROM cdc_catalog.catalog
        WHERE db_engine = 'mariadb'
          AND active = true
          AND snapshot_mode <> 'never'
          AND needs_full_load = true
          AND status NOT IN ('skipped', 'disabled')
          AND (
            status <> 'full_load_in_progress'
            OR EXISTS (
                SELECT 1 FROM cdc_catalog.full_load_checkpoint cp
                WHERE cp.catalog_id = catalog.catalog_id AND cp.phase = 'copy'
            )
          )
        ORDER BY conn_id, source_schema, source_table
        )");
    if (!res || PQresultStatus(res) != PGRES_TUPLES_OK) {
        if (res) {
            PQclear(res);
        }
        throw std::runtime_error("failed to fetch full load targets");
    }
    std::vector<CatalogTableRow> out;
    for (int i = 0; i < PQntuples(res); ++i) {
        CatalogTableRow row;
        row.catalog_id = std::atoll(PQgetvalue(res, i, 0));
        row.conn_id = PQgetvalue(res, i, 1);
        row.source_schema = PQgetvalue(res, i, 2);
        row.source_table = PQgetvalue(res, i, 3);
        row.has_pk = std::string(PQgetvalue(res, i, 4)) == "t";
        row.pk_columns = PQgetvalue(res, i, 5);
        row.snapshot_mode = PQgetvalue(res, i, 6);
        try {
            row.engine_meta = nlohmann::json::parse(PQgetvalue(res, i, 7));
        } catch (...) {
            row.engine_meta = nlohmann::json::object();
        }
        out.push_back(std::move(row));
    }
    PQclear(res);
    return out;
}

void mark_catalog_success(PGconn* pg, long long catalog_id) {
    mark_catalog_full_load_data_ready(pg, catalog_id);
}

void reactivate_full_load_after_cooldown(PGconn* pg, const std::string& conn_id) {
    const int max_retries = pipeline_defaults::kFullLoadMaxFailRetries;
    const int cooldown_min = pipeline_defaults::kFullLoadFailedCooldownMinutes;
    const std::string max_str = std::to_string(max_retries);
    const std::string cooldown_str = std::to_string(cooldown_min);
    const char* vals[] = {conn_id.c_str(), max_str.c_str(), cooldown_str.c_str()};
    pg_exec_params_simple(
        pg,
        R"(
        UPDATE cdc_catalog.catalog
        SET needs_full_load = true,
            engine_meta = COALESCE(engine_meta, '{}'::jsonb) - 'full_load_fail_count',
            updated_at = now()
        WHERE conn_id = $1
          AND db_engine = 'mariadb'
          AND active = true
          AND status = 'failed'
          AND needs_full_load = false
          AND COALESCE((engine_meta->>'full_load_fail_count')::int, 0) >= $2::int
          AND last_error_at < now() - ($3::int * interval '1 minute')
        )",
        3,
        vals);
}

void mark_catalog_failed(
    PGconn* pg,
    long long catalog_id,
    const std::string& conn_id,
    const std::string& error) {
    (void)conn_id;
    const int max_retries = pipeline_defaults::kFullLoadMaxFailRetries;
    const std::string trunc = error.substr(0, 950);
    const std::string id = std::to_string(catalog_id);
    const std::string max_str = std::to_string(max_retries);
    const char* vals[] = {id.c_str(), trunc.c_str(), max_str.c_str()};
    pg_exec_params_simple(
        pg,
        R"(
        UPDATE cdc_catalog.catalog
        SET engine_meta = jsonb_set(
                COALESCE(engine_meta, '{}'::jsonb),
                '{full_load_fail_count}',
                to_jsonb(COALESCE((engine_meta->>'full_load_fail_count')::int, 0) + 1),
                true),
            status = 'failed',
            needs_full_load = CASE
                WHEN COALESCE((engine_meta->>'full_load_fail_count')::int, 0) + 1 >= $3::int THEN false
                ELSE true
            END,
            last_error_at = now(),
            last_error = CASE
                WHEN COALESCE((engine_meta->>'full_load_fail_count')::int, 0) + 1 >= $3::int
                THEN $2 || ' [full-load paused: max retries reached]'
                ELSE $2
            END,
            updated_at = now()
        WHERE catalog_id = $1::bigint
        )",
        3,
        vals);
}

enum class TableLoadOutcome { Success, Skipped, Failed };

std::vector<std::vector<std::string>> group_mariadb_tables_by_fk_level(
    MariaDbConn& conn,
    const std::string& schema,
    const std::vector<std::string>& tables) {
    std::set<std::string> table_set(tables.begin(), tables.end());
    if (table_set.size() <= 1) {
        return {tables};
    }

    std::string escaped_schema;
    escaped_schema.reserve(schema.size());
    for (char c : schema) {
        if (c == '\'') {
            escaped_schema += "''";
        } else {
            escaped_schema += c;
        }
    }
    const std::string sql =
        "SELECT DISTINCT TABLE_NAME, REFERENCED_TABLE_NAME "
        "FROM information_schema.KEY_COLUMN_USAGE "
        "WHERE TABLE_SCHEMA = '" +
        escaped_schema +
        "' AND REFERENCED_TABLE_NAME IS NOT NULL";

    if (mysql_query(conn.handle, sql.c_str()) != 0) {
        return {tables};
    }
    MYSQL_RES* res = mysql_store_result(conn.handle);
    if (!res) {
        return {tables};
    }

    std::unordered_map<std::string, int> in_degree;
    std::unordered_map<std::string, std::vector<std::string>> dependents;
    for (const auto& t : tables) {
        in_degree[t] = 0;
    }

    MYSQL_ROW row;
    while ((row = mysql_fetch_row(res)) != nullptr) {
        if (!row[0] || !row[1]) {
            continue;
        }
        const std::string child = row[0];
        const std::string parent = row[1];
        if (table_set.find(child) == table_set.end() || table_set.find(parent) == table_set.end()) {
            continue;
        }
        if (child == parent) {
            continue;
        }
        in_degree[child] += 1;
        dependents[parent].push_back(child);
    }
    mysql_free_result(res);

    std::queue<std::string> ready;
    for (const auto& t : tables) {
        if (in_degree[t] == 0) {
            ready.push(t);
        }
    }

    std::vector<std::vector<std::string>> levels;
    std::size_t placed = 0;
    while (!ready.empty()) {
        const std::size_t wave = ready.size();
        std::vector<std::string> level;
        level.reserve(wave);
        for (std::size_t i = 0; i < wave; ++i) {
            const std::string current = ready.front();
            ready.pop();
            level.push_back(current);
            placed += 1;
            for (const auto& dep : dependents[current]) {
                in_degree[dep] -= 1;
                if (in_degree[dep] == 0) {
                    ready.push(dep);
                }
            }
        }
        levels.push_back(std::move(level));
    }

    if (placed != tables.size()) {
        return {tables};
    }
    return levels;
}

TableLoadOutcome load_one_table(
    const AppConfig& cfg,
    PGconn* log_pg,
    std::mutex* log_mtx,
    const MariaDbSource& source,
    const CatalogTableRow& target,
    const std::string& batch_id,
    long long& rows_out) {
    const auto start = std::chrono::steady_clock::now();
    rows_out = 0;

    PgConn app_pg(cfg.datasync.conn_string());
    PgConn lake_pg(cfg.datalake.conn_string());
    MariaDbConn mariadb(source);
    const std::size_t batch_size = pipeline_defaults::kFullLoadBatchSizeDefault;
    const int source_sleep_ms = pipeline_defaults::kFullLoadSourceSleepMs;
    const int workers = pipeline_defaults::kFullLoadWorkers;

    const bool incremental = target.wants_incremental();
    log_fl(
        log_pg,
        log_mtx,
        LogLevel::Info,
        batch_id,
        incremental ? "table incremental snapshot started" : "table full load started",
        {{"batch_size", batch_size},
         {"workers", workers},
         {"snapshot_mode", target.snapshot_mode},
         {"incremental", incremental}},
        target.conn_id,
        target.source_schema,
        target.source_table);

    mark_catalog_full_load_in_progress(app_pg.raw, target.catalog_id);

    if (!target.has_pk || target.pk_columns.empty()) {
        mark_catalog_skipped(app_pg.raw, target.catalog_id, "no primary key");
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Warning,
            batch_id,
            "table skipped: no primary key",
            {},
            target.conn_id,
            target.source_schema,
            target.source_table);
        return TableLoadOutcome::Skipped;
    }

    auto cols = fetch_mariadb_columns(mariadb.handle, target.source_schema, target.source_table);
    const auto pk_cols = split_pk_columns(target.pk_columns);
    apply_catalog_pk_columns(cols, pk_cols);

    const int partition_months =
        pipeline_defaults::kLakePartitionMonthsAhead;

    {
        const auto migration =
            migrate_lake_table_schema(lake_pg.raw, target.source_schema, target.source_table, cols);
        lake_analyze_changed_columns(
            lake_pg.raw, app_pg.raw, target.source_schema, target.source_table, migration.migrated_columns);
    }
    ensure_lake_table_base(lake_pg.raw, target.source_schema, target.source_table, cols, partition_months);
    ensure_mirror_apply_pk_index(lake_pg.raw, target.source_schema, target.source_table, pk_cols);

    // F01 schema_only: DDL/lake shape only, no row copy.
    if (target.snapshot_mode == "schema_only") {
        mark_catalog_success(app_pg.raw, target.catalog_id);
        lake_analyze_after_full_load(
            lake_pg.raw, app_pg.raw, target.source_schema, target.source_table);
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Info,
            batch_id,
            "schema_only snapshot complete (no row copy)",
            {},
            target.conn_id,
            target.source_schema,
            target.source_table);
        return TableLoadOutcome::Success;
    }

    acquire_full_load_table_lock(lake_pg.raw, target.catalog_id);
    bool lock_released = false;
    auto release_lock = [&]() {
        if (!lock_released) {
            try {
                release_full_load_table_lock(lake_pg.raw, target.catalog_id);
            } catch (...) {
            }
            lock_released = true;
        }
    };

    full_load::LakeTableSnapshot lake_snapshot;
    try {
    // F08: open GTID watermark on source before chunked copy.
    std::string gtid_open;
    if (incremental) {
        try {
            mariadb_signal::ensure_signal_table(mariadb);
            gtid_open = mariadb_signal::read_gtid_executed(mariadb);
            const std::string key =
                target.conn_id + "." + target.source_schema + "." + target.source_table;
            mariadb_signal::insert_watermark(mariadb, key, "open", gtid_open);
            nlohmann::json meta = target.engine_meta.is_object() ? target.engine_meta : nlohmann::json::object();
            meta["snapshot_kind"] = "incremental";
            meta["gtid_open"] = gtid_open;
            const std::string meta_s = meta.dump();
            const std::string cid = std::to_string(target.catalog_id);
            const char* vals[] = {cid.c_str(), meta_s.c_str()};
            pg_exec_params_simple(
                app_pg.raw,
                "UPDATE cdc_catalog.catalog SET engine_meta = $2::jsonb, capture_during_full_load = true,"
                " updated_at = now() WHERE catalog_id = $1::bigint",
                2,
                vals);
        } catch (const std::exception& ex) {
            log_fl(
                log_pg,
                log_mtx,
                LogLevel::Warning,
                batch_id,
                "incremental watermark open failed (continuing)",
                {{"error", ex.what()}},
                target.conn_id,
                target.source_schema,
                target.source_table);
        }
    }

    std::vector<FullLoadCheckpoint> resume_checkpoints;
    // Non-incremental COPY uses a fresh _dl_load_timestamp; resume without truncate
    // duplicates business keys under the lake composite PK (verify: lake >> source).
    const bool resume_copy = full_load::should_resume_from_copy_checkpoint(
        app_pg.raw,
        lake_pg.raw,
        target.catalog_id,
        target.source_schema,
        target.source_table,
        resume_checkpoints,
        /*allow_resume=*/incremental);

    const MariaDbRetryOptions retry_pre = mariadb_retry_options();
    long long source_rows = fetch_mariadb_row_count(
        mariadb, target.source_schema, target.source_table, retry_pre);

    if (resume_copy) {
        long long checkpoint_rows = 0;
        for (const auto& cp : resume_checkpoints) {
            if (cp.phase == FullLoadPhase::Copy) {
                checkpoint_rows += cp.rows_loaded;
            }
        }
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Info,
            batch_id,
            "full load resumed from checkpoint",
            {{"checkpoint_rows", checkpoint_rows},
             {"worker_checkpoints", static_cast<int>(resume_checkpoints.size())},
             {"source_rows", source_rows}},
            target.conn_id,
            target.source_schema,
            target.source_table);
    } else {
        clear_full_load_checkpoints(app_pg.raw, target.catalog_id);
        full_load::clear_lake_copy_positions(lake_pg.raw, target.catalog_id);
        if (!incremental) {
        lake_snapshot = full_load::preserve_lake_table_snapshot(
            lake_pg.raw, target.source_schema, target.source_table);
        ensure_lake_table_base(
            lake_pg.raw, target.source_schema, target.source_table, cols, partition_months);
        ensure_mirror_apply_pk_index(lake_pg.raw, target.source_schema, target.source_table, pk_cols);
        const auto trunc = full_load::truncate_lake_table_verified(
            lake_pg.raw,
            target.source_schema,
            target.source_table,
            pipeline_defaults::kFullLoadTruncateMaxRetries);
        if (!trunc.ok) {
            log_fl(
                log_pg,
                log_mtx,
                LogLevel::Error,
                batch_id,
                "lake table truncate failed, aborting full load",
                {{"error", trunc.error},
                 {"rows_after_truncate", trunc.rows_after},
                 {"attempts", trunc.attempts}},
                target.conn_id,
                target.source_schema,
                target.source_table);
            full_load::restore_lake_table_snapshot(lake_pg.raw, lake_snapshot);
            release_lock();
            mark_catalog_failed(
                app_pg.raw,
                target.catalog_id,
                target.conn_id,
                "truncate failed: " + trunc.error);
            return TableLoadOutcome::Failed;
        }
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Info,
            batch_id,
            "lake table truncated",
            {{"rows_after_truncate", trunc.rows_after}, {"attempts", trunc.attempts}},
            target.conn_id,
            target.source_schema,
            target.source_table);
        } else {
            log_fl(
                log_pg,
                log_mtx,
                LogLevel::Info,
                batch_id,
                "incremental snapshot: truncate skipped",
                {{"gtid_open", gtid_open}},
                target.conn_id,
                target.source_schema,
                target.source_table);
        }
        FullLoadCheckpoint trunc_cp;
        trunc_cp.catalog_id = target.catalog_id;
        trunc_cp.worker_id = 0;
        trunc_cp.batch_id = batch_id;
        trunc_cp.phase = FullLoadPhase::Truncate;
        trunc_cp.source_rows = source_rows >= 0 ? std::optional<long long>(source_rows) : std::nullopt;
        save_full_load_checkpoint(app_pg.raw, trunc_cp);
    }

    {
        try {
            seed_stream_capture_bookmark_if_needed(
                app_pg.raw, target.conn_id, target.catalog_id, "mariadb", batch_id);
        } catch (const std::exception& ex) {
            log_fl(
                log_pg,
                log_mtx,
                LogLevel::Warning,
                batch_id,
                "stream capture bookmark skipped; continuing full load",
                {{"error", ex.what()}},
                target.conn_id,
                target.source_schema,
                target.source_table);
        }
    }

    const DdlSyncResult ddl = sync_mariadb_ddl_after_truncate(
        lake_pg.raw,
        mariadb.handle,
        target.source_schema,
        target.source_table,
        cols,
        pk_cols,
        app_pg.raw);

    merge_lake_column_nullability(lake_pg.raw, target.source_schema, target.source_table, cols);

    log_fl(
        log_pg,
        log_mtx,
        LogLevel::Info,
        batch_id,
        "ddl sync completed",
        {{"columns_added", ddl.columns_added},
         {"columns_promoted_to_bytea", ddl.columns_widened},
         {"indexes_created", ddl.indexes_created},
         {"foreign_keys_created", ddl.foreign_keys_created}},
        target.conn_id,
        target.source_schema,
        target.source_table);

    {
        FullLoadCheckpoint ddl_cp;
        ddl_cp.catalog_id = target.catalog_id;
        ddl_cp.worker_id = 0;
        ddl_cp.batch_id = batch_id;
        ddl_cp.phase = FullLoadPhase::Ddl;
        ddl_cp.source_rows = source_rows >= 0 ? std::optional<long long>(source_rows) : std::nullopt;
        save_full_load_checkpoint(app_pg.raw, ddl_cp);
    }

    const MariaDbRetryOptions retry = mariadb_retry_options();
    InvalidPkSkipStats skip_stats;
    rows_out = copy_rows_parallel(
        cfg,
        source,
        log_pg,
        log_mtx,
        app_pg.raw,
        mariadb,
        lake_pg,
        target,
        cols,
        pk_cols,
        batch_size,
        source_sleep_ms,
        workers,
        batch_id,
        retry,
        &skip_stats,
        resume_copy ? &resume_checkpoints : nullptr,
        source_rows >= 0 ? std::optional<long long>(source_rows) : std::nullopt,
        incremental,
        app_pg.raw);

    if (incremental) {
        try {
            const std::string gtid_close = mariadb_signal::read_gtid_executed(mariadb);
            const std::string key =
                target.conn_id + "." + target.source_schema + "." + target.source_table;
            mariadb_signal::insert_watermark(mariadb, key, "close", gtid_close);
            nlohmann::json meta = target.engine_meta.is_object() ? target.engine_meta : nlohmann::json::object();
            meta["snapshot_kind"] = "incremental";
            meta["gtid_open"] = gtid_open;
            meta["gtid_close"] = gtid_close;
            const std::string meta_s = meta.dump();
            const std::string cid = std::to_string(target.catalog_id);
            const char* vals[] = {cid.c_str(), meta_s.c_str()};
            pg_exec_params_simple(
                app_pg.raw,
                "UPDATE cdc_catalog.catalog SET engine_meta = $2::jsonb, updated_at = now()"
                " WHERE catalog_id = $1::bigint",
                2,
                vals);
            log_fl(
                log_pg,
                log_mtx,
                LogLevel::Info,
                batch_id,
                "incremental watermark closed",
                {{"gtid_open", gtid_open}, {"gtid_close", gtid_close}},
                target.conn_id,
                target.source_schema,
                target.source_table);
        } catch (const std::exception& ex) {
            log_fl(
                log_pg,
                log_mtx,
                LogLevel::Warning,
                batch_id,
                "incremental watermark close failed",
                {{"error", ex.what()}},
                target.conn_id,
                target.source_schema,
                target.source_table);
        }
    }

    if (skip_stats.count > 0) {
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Warning,
            batch_id,
            "full load skipped rows with invalid primary key",
            {{"rows_skipped", skip_stats.count}, {"pk_samples", skip_stats.samples}},
            target.conn_id,
            target.source_schema,
            target.source_table);
    }

    const long long lake_rows =
        full_load::lake_table_row_count(lake_pg.raw, target.source_schema, target.source_table);
    const auto verify = full_load::verify_full_load_row_counts(
        full_load::build_row_count_verify_request(
            app_pg.raw, target.catalog_id, source_rows, lake_rows, rows_out));
    if (!verify.ok) {
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Error,
            batch_id,
            "full load row count verify failed",
            full_load::row_count_verify_log_context(verify, rows_out),
            target.conn_id,
            target.source_schema,
            target.source_table);
        full_load::restore_lake_table_snapshot(lake_pg.raw, lake_snapshot);
        release_lock();
        mark_catalog_failed(
            app_pg.raw,
            target.catalog_id,
            target.conn_id,
            "row count verify failed: " + verify.message);
        return TableLoadOutcome::Failed;
    }
    full_load::drop_lake_table_snapshot(lake_pg.raw, lake_snapshot);

    const long long history_rows = full_load::seed_scd2_history(
        app_pg.raw, lake_pg.raw, target.catalog_id, target.source_schema, target.source_table, pk_cols);
    if (history_rows >= 0) {
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Info,
            batch_id,
            "scd2 history seeded from full load",
            {{"versions_opened", history_rows}},
            target.conn_id,
            target.source_schema,
            target.source_table);
    }

    mark_catalog_success(app_pg.raw, target.catalog_id);
    lake_analyze_after_full_load(
        lake_pg.raw, app_pg.raw, target.source_schema, target.source_table);
    clear_full_load_checkpoints(app_pg.raw, target.catalog_id);
    full_load::clear_lake_copy_positions(lake_pg.raw, target.catalog_id);

    if (!onboard_table_after_full_load(
            app_pg.raw,
            target.conn_id,
            "mariadb",
            target.catalog_id,
            batch_id,
            target.source_schema,
            target.source_table)) {
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Warning,
            batch_id,
            "table full load copied; cdc enable deferred (daemon will retry onboard)",
            {},
            target.conn_id,
            target.source_schema,
            target.source_table);
    }

    {
        auto completed_ctx = full_load::row_count_verify_log_context(verify, rows_out);
        completed_ctx["duration_ms"] = elapsed_ms(start);
        completed_ctx["workers"] = workers;
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Info,
            batch_id,
            "table full load completed",
            completed_ctx,
            target.conn_id,
            target.source_schema,
            target.source_table);
    }
    release_lock();
    return TableLoadOutcome::Success;
    } catch (const std::exception& ex) {
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Error,
            batch_id,
            "table full load failed",
            {{"error", ex.what()}},
            target.conn_id,
            target.source_schema,
            target.source_table);
        full_load::restore_lake_table_snapshot(lake_pg.raw, lake_snapshot);
        mark_catalog_failed(app_pg.raw, target.catalog_id, target.conn_id, ex.what());
        release_lock();
        throw;
    } catch (...) {
        log_fl(
            log_pg,
            log_mtx,
            LogLevel::Error,
            batch_id,
            "table full load failed",
            {{"error", "unknown exception"}},
            target.conn_id,
            target.source_schema,
            target.source_table);
        full_load::restore_lake_table_snapshot(lake_pg.raw, lake_snapshot);
        mark_catalog_failed(app_pg.raw, target.catalog_id, target.conn_id, "unknown exception");
        release_lock();
        throw;
    }
}

}  // namespace

FullLoadRunStats run_mariadb_full_load(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& batch_id,
    const std::optional<std::string>& conn_id_filter) {
    const auto run_start = std::chrono::steady_clock::now();
    FullLoadRunStats stats;

    PgConn app_pg(cfg.datasync.conn_string());

    log_fl(
        log_pg,
        nullptr,
        LogLevel::Info,
        batch_id,
        "full load started",
        {{"batch_size", pipeline_defaults::kFullLoadBatchSizeDefault},
         {"workers", pipeline_defaults::kFullLoadWorkers},
         {"parallel_tables", kFullLoadParallelTables}});

    if (conn_id_filter && !conn_id_filter->empty()) {
        reset_full_load_in_progress_for_conn(app_pg.raw, *conn_id_filter, "mariadb");
        clear_stale_full_load_in_progress(
            app_pg.raw,
            *conn_id_filter,
            "mariadb",
            pipeline_defaults::kFullLoadStaleInProgressMinutes);
    }

    const auto targets_all = fetch_full_load_targets(app_pg.raw);
    std::vector<CatalogTableRow> targets;
    targets.reserve(targets_all.size());
    for (const auto& row : targets_all) {
        if (conn_id_filter && !conn_id_filter->empty() && row.conn_id != *conn_id_filter) {
            continue;
        }
        targets.push_back(row);
    }
    log_fl(log_pg, nullptr, LogLevel::Info, batch_id, "full load targets loaded", {{"table_count", targets.size()}});

    std::set<std::string> conn_ids;
    for (const auto& t : targets) {
        conn_ids.insert(t.conn_id);
    }
    for (const auto& cid : conn_ids) {
        recover_full_load_for_checkpoint_resume(app_pg.raw, cid, "mariadb", batch_id);
        const int stale_minutes =
            pipeline_defaults::kFullLoadStaleInProgressMinutes;
        clear_stale_full_load_in_progress(app_pg.raw, cid, "mariadb", stale_minutes);
    }

    if (targets.empty()) {
        log_fl(log_pg, nullptr, LogLevel::Info, batch_id, "full load completed", {{"tables_processed", 0}});
        return stats;
    }

    std::map<std::string, std::vector<CatalogTableRow>> by_conn;
    for (const auto& t : targets) {
        by_conn[t.conn_id].push_back(t);
    }

    std::mutex log_mtx;
    std::mutex stats_mtx;

    for (auto& [conn_id, conn_targets] : by_conn) {
        const MariaDbSource* src = find_mariadb_source(cfg, conn_id);
        if (!src) {
            for (const auto& t : conn_targets) {
                stats.tables_processed += 1;
                stats.tables_failed += 1;
                log_fl(
                    log_pg,
                    nullptr,
                    LogLevel::Error,
                    batch_id,
                    "unknown conn_id in runtime config scope",
                    {{"conn_id", conn_id}},
                    conn_id,
                    t.source_schema,
                    t.source_table);
            }
            continue;
        }

        MariaDbConn order_db(*src);
        reactivate_full_load_after_cooldown(app_pg.raw, conn_id);

        const MariaDbPreflightResult preflight = check_mariadb_load_ready(order_db.handle);
        for (const auto& w : preflight.warnings) {
            log_fl(
                log_pg,
                nullptr,
                LogLevel::Warning,
                batch_id,
                "mariadb cdc preflight warning",
                {{"detail", w}},
                conn_id);
        }
        if (!preflight.ok) {
            nlohmann::json err_ctx = nlohmann::json::array();
            for (const auto& e : preflight.errors) {
                err_ctx.push_back(e);
            }
            stats.tables_processed += static_cast<int>(conn_targets.size());
            stats.tables_failed += static_cast<int>(conn_targets.size());
            log_fl(
                log_pg,
                nullptr,
                LogLevel::Error,
                batch_id,
                "full load conn skipped: mariadb load preflight failed",
                {{"errors", err_ctx}},
                conn_id);
            continue;
        }

        const int parallel_tables = kFullLoadParallelTables;
        stats.conn_ids.insert(conn_id);

        try {
            if (capture_binlog_position_t0_if_absent(app_pg.raw, order_db.handle, conn_id)) {
                log_fl(
                    log_pg,
                    nullptr,
                    LogLevel::Info,
                    batch_id,
                    "binlog T0 captured at full load start",
                    {},
                    conn_id);
            } else {
                log_fl(
                    log_pg,
                    nullptr,
                    LogLevel::Info,
                    batch_id,
                    "binlog T0 already set — skip",
                    {},
                    conn_id);
            }
        } catch (const std::exception& ex) {
            log_fl(
                log_pg,
                nullptr,
                LogLevel::Warning,
                batch_id,
                "binlog T0 capture failed",
                {{"error", ex.what()}},
                conn_id);
        }

        std::map<std::string, std::vector<CatalogTableRow>> by_schema;
        for (const auto& t : conn_targets) {
            by_schema[t.source_schema].push_back(t);
        }

        for (auto& [schema, rows] : by_schema) {
            std::vector<std::string> names;
            std::map<std::string, CatalogTableRow> row_by_table;
            names.reserve(rows.size());
            for (const auto& row : rows) {
                names.push_back(row.source_table);
                row_by_table[row.source_table] = row;
            }

            const auto levels = group_mariadb_tables_by_fk_level(order_db, schema, names);

            log_fl(
                log_pg,
                nullptr,
                LogLevel::Info,
                batch_id,
                "fk load level resolved",
                {{"schema", schema}, {"levels", levels.size()}, {"parallel_tables", parallel_tables}},
                conn_id);

            for (const auto& level : levels) {
                for (std::size_t batch_start = 0; batch_start < level.size();
                     batch_start += static_cast<std::size_t>(parallel_tables)) {
                    const std::size_t batch_end =
                        std::min(batch_start + static_cast<std::size_t>(parallel_tables), level.size());
                    std::vector<std::thread> pool;
                    pool.reserve(batch_end - batch_start);

                    for (std::size_t i = batch_start; i < batch_end; ++i) {
                        const CatalogTableRow target = row_by_table[level[i]];
                        pool.emplace_back([&, target]() {
                        long long rows = 0;
                        try {
                            const auto outcome = load_one_table(cfg, log_pg, &log_mtx, *src, target, batch_id, rows);
                            std::lock_guard<std::mutex> lock(stats_mtx);
                            stats.tables_processed += 1;
                            if (outcome == TableLoadOutcome::Success) {
                                stats.tables_success += 1;
                                stats.total_rows += rows;
                            } else if (outcome == TableLoadOutcome::Skipped) {
                                stats.tables_skipped += 1;
                            } else {
                                stats.tables_failed += 1;
                            }
                        } catch (const std::exception& ex) {
                            try {
                                PgConn fail_pg(cfg.datasync.conn_string());
                                mark_catalog_failed(fail_pg.raw, target.catalog_id, target.conn_id, ex.what());
                            } catch (...) {
                            }
                            std::lock_guard<std::mutex> lock(stats_mtx);
                            stats.tables_processed += 1;
                            stats.tables_failed += 1;
                        }
                    });
                }

                for (auto& thread : pool) {
                    thread.join();
                }
            }
            }
        }

    }

    log_fl(
        log_pg,
        nullptr,
        LogLevel::Info,
        batch_id,
        stats.tables_failed == 0 ? "full load completed" : "full load completed with errors",
        {{"tables_processed", stats.tables_processed},
         {"tables_success", stats.tables_success},
         {"tables_skipped", stats.tables_skipped},
         {"tables_failed", stats.tables_failed},
         {"total_rows", stats.total_rows},
         {"duration_ms", elapsed_ms(run_start)}});

    return stats;
}
