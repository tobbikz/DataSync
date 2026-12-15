#include "daemon_full_load.hpp"

#include "capture_common.hpp"
#include "config.hpp"
#include "control_plane.hpp"
#include "full_load_checkpoint.hpp"
#include "full_load_common.hpp"
#include "mariadb_full_load.hpp"
#include "mongo_full_load.hpp"
#include "mssql_full_load.hpp"
#include "obs_log.hpp"
#include "pg_conn.hpp"
#include "pipeline_defaults.hpp"

#include <dirent.h>
#include <fcntl.h>

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

struct ConnFullLoadSlot {
    std::mutex mu;
    std::atomic<pid_t> child_pid{-1};
};

std::mutex g_conn_lock_registry_mu;
std::map<std::string, std::shared_ptr<ConnFullLoadSlot>> g_conn_slots;

std::shared_ptr<ConnFullLoadSlot> conn_full_load_slot(const std::string& conn_id) {
    std::lock_guard<std::mutex> guard(g_conn_lock_registry_mu);
    auto& slot = g_conn_slots[conn_id];
    if (!slot) {
        slot = std::make_shared<ConnFullLoadSlot>();
    }
    return slot;
}

bool cmdline_contains_full_load_for_conn(const std::string& conn_id) {
    DIR* dir = opendir("/proc");
    if (!dir) {
        return false;
    }

    bool found = false;
    for (dirent* ent = readdir(dir); ent != nullptr; ent = readdir(dir)) {
        if (!ent->d_name || ent->d_name[0] < '0' || ent->d_name[0] > '9') {
            continue;
        }
        const std::string cmdline_path = std::string("/proc/") + ent->d_name + "/cmdline";
        std::ifstream in(cmdline_path, std::ios::binary);
        if (!in) {
            continue;
        }
        std::string cmdline((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        std::vector<std::string> args;
        args.reserve(8);
        for (std::size_t i = 0; i < cmdline.size();) {
            const std::size_t start = i;
            while (i < cmdline.size() && cmdline[i] != '\0') {
                ++i;
            }
            if (start < i) {
                args.emplace_back(cmdline.data() + start, i - start);
            }
            ++i;
        }
        bool seen_full_load = false;
        for (std::size_t i = 0; i < args.size(); ++i) {
            if (args[i] == "full-load") {
                seen_full_load = true;
            }
            if (seen_full_load && args[i] == "--conn-id" && i + 1 < args.size() && args[i + 1] == conn_id) {
                found = true;
                break;
            }
        }
        if (found) {
            break;
        }
    }
    closedir(dir);
    return found;
}

pid_t full_load_subprocess_pid_for_conn(const std::string& conn_id) {
    const auto slot = conn_full_load_slot(conn_id);
    const pid_t tracked = slot->child_pid.load();
    if (tracked > 0 && kill(tracked, 0) == 0) {
        return tracked;
    }
    DIR* dir = opendir("/proc");
    if (!dir) {
        return -1;
    }
    pid_t found = -1;
    for (dirent* ent = readdir(dir); ent != nullptr; ent = readdir(dir)) {
        if (!ent->d_name || ent->d_name[0] < '0' || ent->d_name[0] > '9') {
            continue;
        }
        const std::string cmdline_path = std::string("/proc/") + ent->d_name + "/cmdline";
        std::ifstream in(cmdline_path, std::ios::binary);
        if (!in) {
            continue;
        }
        std::string cmdline((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        if (cmdline.find("full-load") == std::string::npos || cmdline.find(conn_id) == std::string::npos) {
            continue;
        }
        found = static_cast<pid_t>(std::atoi(ent->d_name));
        break;
    }
    closedir(dir);
    return found;
}

bool full_load_subprocess_alive_for_conn(const std::string& conn_id) {
    return full_load_subprocess_pid_for_conn(conn_id) > 0 ||
           cmdline_contains_full_load_for_conn(conn_id);
}

struct CopyProgressSnapshot {
    bool has_checkpoint{false};
    int age_minutes{0};
    int in_progress_age_minutes{0};
    std::string last_updated;
};

CopyProgressSnapshot copy_progress_for_conn(PGconn* pg, const std::string& conn_id) {
    CopyProgressSnapshot out;
    if (!pg || conn_id.empty()) {
        return out;
    }
    const char* vals[] = {conn_id.c_str()};
    PGresult* res = PQexecParams(
        pg,
        R"(
        SELECT
          COALESCE((
            SELECT MAX(cp.updated_at)::text
              FROM cdc_catalog.full_load_checkpoint cp
              JOIN cdc_catalog.catalog c ON c.catalog_id = cp.catalog_id
             WHERE c.conn_id = $1 AND cp.phase = 'copy'
          ), ''),
          COALESCE((
            SELECT EXTRACT(EPOCH FROM (now() - MAX(cp.updated_at))) / 60
              FROM cdc_catalog.full_load_checkpoint cp
              JOIN cdc_catalog.catalog c ON c.catalog_id = cp.catalog_id
             WHERE c.conn_id = $1 AND cp.phase = 'copy'
          ), 0)::int,
          COALESCE((
            SELECT EXTRACT(EPOCH FROM (now() - MAX(c.updated_at))) / 60
              FROM cdc_catalog.catalog c
             WHERE c.conn_id = $1
               AND c.status = 'full_load_in_progress'::cdc_catalog.replication_status
          ), 0)::int
        )",
        1,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        out.last_updated = PQgetvalue(res, 0, 0);
        out.has_checkpoint = !out.last_updated.empty();
        out.age_minutes = std::atoi(PQgetvalue(res, 0, 1));
        out.in_progress_age_minutes = std::atoi(PQgetvalue(res, 0, 2));
    }
    if (res) {
        PQclear(res);
    }
    return out;
}

bool copy_progress_stale(PGconn* pg, const std::string& conn_id) {
    const CopyProgressSnapshot snap = copy_progress_for_conn(pg, conn_id);
    const int stall = pipeline_defaults::kFullLoadCopyNoProgressMinutes;
    if (snap.has_checkpoint && snap.age_minutes >= stall) {
        return true;
    }
    // Truncate/ensure hang: in progress but no copy checkpoint yet.
    return !snap.has_checkpoint && snap.in_progress_age_minutes >= stall;
}

void terminate_full_load_pid(pid_t pid) {
    if (pid <= 0) {
        return;
    }
    kill(pid, SIGTERM);
    std::this_thread::sleep_for(std::chrono::seconds(2));
    if (kill(pid, 0) == 0) {
        kill(pid, SIGKILL);
    }
    int status = 0;
    waitpid(pid, &status, WNOHANG);
}

struct SpawnWaitResult {
    int exit_code{127};
    bool timed_out{false};
    pid_t child_pid{-1};
};

SpawnWaitResult spawn_wait_with_timeout(
    const std::vector<std::string>& args,
    int timeout_seconds,
    ConnFullLoadSlot* slot,
    PGconn* log_pg,
    const std::string& conn_id,
    std::string* stderr_tail) {
    SpawnWaitResult out;
    if (args.empty()) {
        return out;
    }

    std::vector<char*> argv;
    argv.reserve(args.size() + 1);
    for (const auto& arg : args) {
        argv.push_back(const_cast<char*>(arg.c_str()));
    }
    argv.push_back(nullptr);

    int errpipe[2] = {-1, -1};
    if (pipe(errpipe) != 0) {
        errpipe[0] = errpipe[1] = -1;
    }

    const pid_t pid = fork();
    if (pid < 0) {
        if (errpipe[0] >= 0) {
            close(errpipe[0]);
            close(errpipe[1]);
        }
        return out;
    }
    if (pid == 0) {
        if (errpipe[1] >= 0) {
            dup2(errpipe[1], STDERR_FILENO);
            close(errpipe[0]);
            close(errpipe[1]);
        }
        execvp(argv[0], argv.data());
        _exit(127);
    }

    if (errpipe[1] >= 0) {
        close(errpipe[1]);
    }
    if (errpipe[0] >= 0) {
        const int flags = fcntl(errpipe[0], F_GETFL, 0);
        if (flags >= 0) {
            fcntl(errpipe[0], F_SETFL, flags | O_NONBLOCK);
        }
    }

    out.child_pid = pid;
    if (slot) {
        slot->child_pid.store(pid);
    }

    const bool wait_forever = timeout_seconds <= 0;
    const auto deadline = wait_forever
                              ? std::chrono::steady_clock::time_point::max()
                              : (std::chrono::steady_clock::now() +
                                 std::chrono::seconds(timeout_seconds));
    auto last_progress_check = std::chrono::steady_clock::now();

    auto drain_stderr = [&]() {
        if (errpipe[0] < 0 || !stderr_tail) {
            return;
        }
        char buf[512];
        for (;;) {
            const ssize_t n = read(errpipe[0], buf, sizeof(buf));
            if (n <= 0) {
                break;
            }
            stderr_tail->append(buf, static_cast<std::size_t>(n));
            if (stderr_tail->size() > 4000) {
                stderr_tail->erase(0, stderr_tail->size() - 4000);
            }
        }
    };

    for (;;) {
        drain_stderr();
        int status = 0;
        const pid_t got = waitpid(pid, &status, WNOHANG);
        if (got == pid) {
            drain_stderr();
            if (WIFEXITED(status)) {
                out.exit_code = WEXITSTATUS(status);
            } else {
                out.exit_code = 1;
            }
            break;
        }
        if (got < 0 && errno != EINTR) {
            break;
        }

        const auto now = std::chrono::steady_clock::now();
        if (!wait_forever && now >= deadline) {
            out.timed_out = true;
            terminate_full_load_pid(pid);
            waitpid(pid, &status, 0);
            out.exit_code = 124;
            break;
        }

        if (log_pg && now - last_progress_check >= std::chrono::seconds(30)) {
            last_progress_check = now;
            if (copy_progress_stale(log_pg, conn_id)) {
                out.timed_out = true;
                terminate_full_load_pid(pid);
                waitpid(pid, &status, 0);
                out.exit_code = 124;
                break;
            }
        }

        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    if (errpipe[0] >= 0) {
        close(errpipe[0]);
    }
    if (slot) {
        slot->child_pid.store(-1);
    }
    return out;
}

std::string self_binary_path() {
    char buf[4096];
    const ssize_t n = readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n <= 0) {
        return "DataSync";
    }
    buf[n] = '\0';
    return std::string(buf);
}

}  // namespace

bool full_load_conn_busy(const std::string& conn_id) {
    const auto slot = conn_full_load_slot(conn_id);
    std::unique_lock<std::mutex> lock(slot->mu, std::try_to_lock);
    return !lock.owns_lock();
}

bool full_load_subprocess_running(const std::string& conn_id) {
    return full_load_subprocess_alive_for_conn(conn_id);
}

namespace {

bool legacy_full_load_gate_blocks(PGconn* pg, const std::string& conn_id) {
    recover_hung_full_load_subprocess(pg, conn_id, "");
    if (full_load_subprocess_running(conn_id)) {
        return true;
    }
    if (pg != nullptr && conn_has_active_copy_checkpoints(pg, conn_id)) {
        return true;
    }
    return false;
}

}  // namespace

std::string conn_db_engine_from_pg(PGconn* pg, const std::string& conn_id) {
    if (!pg || conn_id.empty()) {
        return "";
    }
    const char* vals[] = {conn_id.c_str()};
    PGresult* res = PQexecParams(
        pg,
        R"(
        SELECT db_engine::text
        FROM cdc_catalog.connections
        WHERE alias = $1
        LIMIT 1
        )",
        1,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    std::string engine;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        const char* v = PQgetvalue(res, 0, 0);
        if (v && v[0]) {
            engine = v;
        }
    }
    if (res) {
        PQclear(res);
    }
    return engine;
}

CaptureBranchCounts count_capture_branch_tables(
    PGconn* pg,
    const std::string& conn_id,
    const std::string& db_engine) {
    CaptureBranchCounts out;
    if (!pg || conn_id.empty() || db_engine.empty()) {
        return out;
    }
    const char* vals[] = {conn_id.c_str(), db_engine.c_str()};
    PGresult* res = PQexecParams(
        pg,
        R"(
        SELECT
            COUNT(*) FILTER (
                WHERE c.active = true
                  AND c.cdc_enabled = true
                  AND c.has_pk = true
                  AND NOT c.needs_full_load
                  AND c.status NOT IN ('skipped', 'disabled')
            )::int AS main_branch,
            COUNT(*) FILTER (
                WHERE c.active = true
                  AND c.cdc_enabled = true
                  AND c.has_pk = true
                  AND c.needs_full_load = true
                  AND c.capture_during_full_load = true
                  AND c.status NOT IN ('skipped', 'disabled')
            )::int AS stream_branch
        FROM cdc_catalog.catalog c
        WHERE c.conn_id = $1
          AND c.db_engine = $2::cdc_catalog.db_engine
        )",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        const char* main_val = PQgetvalue(res, 0, 0);
        const char* stream_val = PQgetvalue(res, 0, 1);
        out.main_branch = main_val ? std::atoi(main_val) : 0;
        out.stream_branch = stream_val ? std::atoi(stream_val) : 0;
    }
    if (res) {
        PQclear(res);
    }
    return out;
}

bool full_load_gate_blocks_capture(
    PGconn* pg,
    const std::string& conn_id,
    const std::string& db_engine) {
    const CaptureBranchCounts branches = count_capture_branch_tables(pg, conn_id, db_engine);
    if (branches.main_branch > 0 || branches.stream_branch > 0) {
        return false;
    }
    return legacy_full_load_gate_blocks(pg, conn_id);
}

bool full_load_gate_blocks_onboard(PGconn* pg, const std::string& conn_id) {
    return legacy_full_load_gate_blocks(pg, conn_id);
}

bool full_load_gate_blocks_cdc(PGconn* pg, const std::string& conn_id) {
    return full_load_gate_blocks_onboard(pg, conn_id);
}

int clear_stale_copy_checkpoints_blocking_cdc(
    PGconn* pg,
    const std::string& conn_id,
    int stale_minutes,
    const std::string& batch_id) {
    if (!pg || conn_id.empty()) {
        return 0;
    }
    recover_hung_full_load_subprocess(pg, conn_id, batch_id);
    if (full_load_subprocess_running(conn_id)) {
        return 0;
    }
    if (stale_minutes <= 0) {
        stale_minutes = pipeline_defaults::kFullLoadStaleInProgressMinutes;
    }
    const std::string mins = std::to_string(stale_minutes);
    const char* vals[] = {conn_id.c_str(), mins.c_str()};
    PGresult* res = PQexecParams(
        pg,
        R"(
        WITH stale AS (
            SELECT cp.catalog_id, cp.worker_id, c.source_schema, c.source_table, c.status::text AS catalog_status
            FROM cdc_catalog.full_load_checkpoint cp
            JOIN cdc_catalog.catalog c ON c.catalog_id = cp.catalog_id
            WHERE c.conn_id = $1
              AND cp.phase = 'copy'
              AND (
                  c.needs_full_load = false
                  OR c.status IN ('success', 'failed', 'skipped', 'disabled')
                  OR cp.updated_at < now() - make_interval(mins => $2::int)
              )
        ),
        deleted AS (
            DELETE FROM cdc_catalog.full_load_checkpoint cp
            USING stale s
            WHERE cp.catalog_id = s.catalog_id
              AND cp.worker_id = s.worker_id
            RETURNING s.catalog_id, s.worker_id, s.source_schema, s.source_table, s.catalog_status
        ),
        reset AS (
            UPDATE cdc_catalog.catalog c
            SET status = 'pending',
                updated_at = now()
            FROM deleted d
            WHERE c.catalog_id = d.catalog_id
              AND c.status = 'full_load_in_progress'::cdc_catalog.replication_status
            RETURNING c.catalog_id
        )
        SELECT d.catalog_id, d.worker_id, d.source_schema, d.source_table, d.catalog_status
        FROM deleted d
        )",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    int cleared = 0;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK) {
        cleared = PQntuples(res);
        if (cleared > 0) {
            nlohmann::json sample = nlohmann::json::array();
            for (int i = 0; i < cleared && i < 10; ++i) {
                sample.push_back({
                    {"catalog_id", std::atoll(PQgetvalue(res, i, 0))},
                    {"worker_id", std::atoi(PQgetvalue(res, i, 1))},
                    {"source_schema", PQgetvalue(res, i, 2)},
                    {"source_table", PQgetvalue(res, i, 3)},
                    {"catalog_status", PQgetvalue(res, i, 4)},
                });
            }
            log_write(pg, {
                .level = LogLevel::Warning,
                .component = "cdc_daemon",
                .message = "stale copy checkpoint cleared; CDC gate unblocked",
                .batch_id = batch_id,
                .conn_id = conn_id,
                .source_schema = std::nullopt,
                .source_table = std::nullopt,
                .context = {
                    {"checkpoints_cleared", cleared},
                    {"stale_minutes", stale_minutes},
                    {"sample", sample},
                },
            });
        }
    }
    if (res) {
        PQclear(res);
    }
    return cleared;
}

bool recover_hung_full_load_subprocess(
    PGconn* pg,
    const std::string& conn_id,
    const std::string& batch_id) {
    if (!pg || conn_id.empty() || !full_load_subprocess_running(conn_id)) {
        return false;
    }
    const int stall_min = pipeline_defaults::kFullLoadCopyNoProgressMinutes;
    const std::string stall_str = std::to_string(stall_min);
    const char* vals[] = {conn_id.c_str(), stall_str.c_str()};
    // Stall if copy checkpoints stopped, or the load never left truncate/ensure
    // (full_load_in_progress with no fresh copy checkpoint).
    PGresult* res = PQexecParams(
        pg,
        R"(
        SELECT
          COALESCE((
            SELECT MAX(cp.updated_at)::text
              FROM cdc_catalog.full_load_checkpoint cp
              JOIN cdc_catalog.catalog c ON c.catalog_id = cp.catalog_id
             WHERE c.conn_id = $1 AND cp.phase = 'copy'
          ), '') AS last_copy_at,
          COALESCE((
            SELECT EXTRACT(EPOCH FROM (now() - MAX(cp.updated_at))) / 60
              FROM cdc_catalog.full_load_checkpoint cp
              JOIN cdc_catalog.catalog c ON c.catalog_id = cp.catalog_id
             WHERE c.conn_id = $1 AND cp.phase = 'copy'
          ), 0)::int AS copy_age_min,
          COALESCE((
            SELECT EXTRACT(EPOCH FROM (now() - MAX(c.updated_at))) / 60
              FROM cdc_catalog.catalog c
             WHERE c.conn_id = $1
               AND c.status = 'full_load_in_progress'::cdc_catalog.replication_status
          ), 0)::int AS in_progress_age_min,
          EXISTS (
            SELECT 1 FROM cdc_catalog.full_load_checkpoint cp
            JOIN cdc_catalog.catalog c ON c.catalog_id = cp.catalog_id
            WHERE c.conn_id = $1 AND cp.phase = 'copy'
          ) AS has_copy_checkpoint
        )",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    std::string last_updated;
    int copy_age_min = 0;
    int in_progress_age_min = 0;
    bool has_checkpoint = false;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        last_updated = PQgetvalue(res, 0, 0);
        copy_age_min = std::atoi(PQgetvalue(res, 0, 1));
        in_progress_age_min = std::atoi(PQgetvalue(res, 0, 2));
        has_checkpoint = PQgetvalue(res, 0, 3)[0] == 't';
    }
    if (res) {
        PQclear(res);
    }

    const bool copy_stalled = has_checkpoint && copy_age_min >= stall_min;
    const bool pre_copy_stalled = !has_checkpoint && in_progress_age_min >= stall_min;
    if (!copy_stalled && !pre_copy_stalled) {
        return false;
    }

    const pid_t pid = full_load_subprocess_pid_for_conn(conn_id);
    log_write(pg, {
        .level = LogLevel::Warning,
        .component = "cdc_daemon",
        .message = copy_stalled
            ? "hung full-load child killed; copy checkpoints stopped advancing"
            : "hung full-load child killed; full_load_in_progress with no copy progress",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {
            {"child_pid", static_cast<long long>(pid)},
            {"last_checkpoint_at", last_updated},
            {"copy_age_minutes", copy_age_min},
            {"in_progress_age_minutes", in_progress_age_min},
            {"no_progress_minutes", stall_min},
            {"pre_copy_stall", pre_copy_stalled},
        },
    });
    terminate_full_load_pid(pid);
    {
        const auto slot = conn_full_load_slot(conn_id);
        slot->child_pid.store(-1);
    }

    // Free the conn gate: drop stale copy rows and re-queue in-progress tables.
    PGresult* clear_res = PQexecParams(
        pg,
        R"(
        WITH doomed AS (
            SELECT c.catalog_id
              FROM cdc_catalog.catalog c
             WHERE c.conn_id = $1
               AND (
                    c.status = 'full_load_in_progress'::cdc_catalog.replication_status
                    OR EXISTS (
                        SELECT 1 FROM cdc_catalog.full_load_checkpoint cp
                         WHERE cp.catalog_id = c.catalog_id AND cp.phase = 'copy'
                    )
                   )
        ),
        del AS (
            DELETE FROM cdc_catalog.full_load_checkpoint cp
             USING doomed d
             WHERE cp.catalog_id = d.catalog_id
            RETURNING cp.catalog_id
        ),
        reset AS (
            UPDATE cdc_catalog.catalog c
               SET status = 'pending'::cdc_catalog.replication_status,
                   needs_full_load = true,
                   last_error = 'full-load child killed: copy stalled / no progress',
                   last_error_at = now(),
                   updated_at = now()
              FROM doomed d
             WHERE c.catalog_id = d.catalog_id
               AND c.status = 'full_load_in_progress'::cdc_catalog.replication_status
            RETURNING c.catalog_id
        )
        SELECT
          (SELECT COUNT(*)::int FROM del) AS checkpoints_cleared,
          (SELECT COUNT(*)::int FROM reset) AS tables_reset
        )",
        1,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    int checkpoints_cleared = 0;
    int tables_reset = 0;
    if (clear_res && PQresultStatus(clear_res) == PGRES_TUPLES_OK && PQntuples(clear_res) > 0) {
        checkpoints_cleared = std::atoi(PQgetvalue(clear_res, 0, 0));
        tables_reset = std::atoi(PQgetvalue(clear_res, 0, 1));
    }
    if (clear_res) {
        PQclear(clear_res);
    }
    log_write(pg, {
        .level = LogLevel::Info,
        .component = "cdc_daemon",
        .message = "hung full-load cleanup: checkpoints cleared and tables re-queued",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .context = {
            {"checkpoints_cleared", checkpoints_cleared},
            {"tables_reset", tables_reset},
        },
    });
    return true;
}

bool try_recover_stale_full_load_lock(
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id) {
    recover_hung_full_load_subprocess(log_pg, conn_id, batch_id);
    if (full_load_subprocess_running(conn_id)) {
        if (log_pg) {
            const CopyProgressSnapshot snap = copy_progress_for_conn(log_pg, conn_id);
            log_write(log_pg, {
                .level = LogLevel::Warning,
                .component = "cdc_daemon",
                .message = "full-load gate held by live child",
                .batch_id = batch_id,
                .conn_id = conn_id,
                .source_schema = std::nullopt,
                .source_table = std::nullopt,
                .context = {
                    {"subprocess_running", true},
                    {"child_pid", static_cast<long long>(full_load_subprocess_pid_for_conn(conn_id))},
                    {"copy_age_minutes", snap.age_minutes},
                    {"in_progress_age_minutes", snap.in_progress_age_minutes},
                    {"has_copy_checkpoint", snap.has_checkpoint},
                    {"no_progress_minutes", pipeline_defaults::kFullLoadCopyNoProgressMinutes},
                },
            });
        }
        return false;
    }

    const auto slot = conn_full_load_slot(conn_id);
    const pid_t tracked = slot->child_pid.load();
    if (tracked > 0) {
        int status = 0;
        waitpid(tracked, &status, WNOHANG);
        slot->child_pid.store(-1);
    }

    std::unique_lock<std::mutex> lock(slot->mu, std::try_to_lock);
    if (!lock.owns_lock()) {
        if (log_pg) {
            log_write(log_pg, {
                .level = LogLevel::Warning,
                .component = "cdc_daemon",
                .message = "full-load lock still held in-process; no live subprocess (restart daemon if stuck)",
                .batch_id = batch_id,
                .conn_id = conn_id,
                .source_schema = std::nullopt,
                .source_table = std::nullopt,
                .context = {{"tracked_child_pid", static_cast<long long>(tracked)}},
            });
        }
        return false;
    }

    slot->child_pid.store(-1);
    if (log_pg) {
        log_write(log_pg, {
            .level = LogLevel::Info,
            .component = "cdc_daemon",
            .message = "stale full-load conn lock recovered (no live subprocess)",
            .batch_id = batch_id,
            .conn_id = conn_id,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
        });
    }
    return true;
}

std::optional<DaemonFullLoadOutcome> try_run_daemon_full_load_isolated(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id) {
    const auto slot = conn_full_load_slot(conn_id);
    std::unique_lock<std::mutex> lock(slot->mu, std::try_to_lock);
    if (!lock.owns_lock()) {
        return std::nullopt;
    }
    return run_daemon_full_load_isolated(cfg, log_pg, conn_id, batch_id);
}

int run_conn_full_load(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& batch_id,
    const std::string& conn_id) {
    const std::string engine = conn_engine(cfg, conn_id);
    const std::optional<std::string> conn_filter = conn_id;

    if (engine == "mssql") {
        const auto stats = run_mssql_full_load(cfg, log_pg, batch_id, conn_filter);
        return full_load_process_exit_code(stats);
    }
    if (engine == "mongodb") {
        const auto stats = run_mongo_full_load(cfg, log_pg, batch_id, conn_filter);
        return full_load_process_exit_code(stats);
    }
    const auto stats = run_mariadb_full_load(cfg, log_pg, batch_id, conn_filter);
    return full_load_process_exit_code(stats);
}

DaemonFullLoadOutcome run_daemon_full_load_isolated(
    const AppConfig& cfg,
    PGconn* log_pg,
    const std::string& conn_id,
    const std::string& batch_id) {
    DaemonFullLoadOutcome outcome;
    const std::string db_engine = conn_engine(cfg, conn_id);
    outcome.pending_tables = count_full_load_pending(log_pg, conn_id, db_engine);
    if (outcome.pending_tables <= 0) {
        return outcome;
    }

    outcome.ran = true;

    recover_hung_full_load_subprocess(log_pg, conn_id, batch_id);
    if (!full_load_subprocess_running(conn_id)) {
        reset_full_load_in_progress_for_conn(log_pg, conn_id, db_engine);
    }

    log_write(log_pg, {
        .level = LogLevel::Info,
        .component = "cdc_daemon",
        .message = "daemon full-load phase started",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {
            {"db_engine", db_engine},
            {"pending_tables", outcome.pending_tables},
            {"phase", "full_load"},
        },
    });

    const std::string binary = self_binary_path();
    std::vector<std::string> args = {
        binary,
        "full-load",
        "--conn-id",
        conn_id,
        "--skip-onboard",
    };
    if (const char* config_path = std::getenv("DATASYNC_CONFIG")) {
        args.push_back("--config");
        args.push_back(config_path);
    }

    const auto slot = conn_full_load_slot(conn_id);
    const int timeout_minutes = pipeline_defaults::kFullLoadDaemonSubprocessTimeoutMinutes;
    const int timeout_seconds = timeout_minutes <= 0 ? 0 : timeout_minutes * 60;
    std::string stderr_tail;
    const SpawnWaitResult spawn = spawn_wait_with_timeout(
        args,
        timeout_seconds,
        slot.get(),
        log_pg,
        conn_id,
        &stderr_tail);
    outcome.exit_code = spawn.exit_code;

    if (spawn.timed_out || outcome.exit_code != 0) {
        try {
            PgConn lake(cfg.datalake.conn_string());
            const int restored = full_load::restore_abandoned_lake_snapshots(log_pg, lake.raw, conn_id);
            if (restored > 0) {
                log_write(log_pg, {
                    .level = LogLevel::Warning,
                    .component = "cdc_daemon",
                    .message = "restored lake snapshots after full-load child stopped",
                    .batch_id = batch_id,
                    .conn_id = conn_id,
                    .context = {{"restored", restored}, {"exit_code", outcome.exit_code}},
                });
            }
        } catch (const std::exception& ex) {
            log_write(log_pg, {
                .level = LogLevel::Warning,
                .component = "cdc_daemon",
                .message = "lake snapshot restore after full-load stop failed",
                .batch_id = batch_id,
                .conn_id = conn_id,
                .context = {{"error", ex.what()}},
            });
        }
    }

    if (spawn.timed_out) {
        recover_full_load_for_checkpoint_resume(log_pg, conn_id, db_engine, batch_id);
        reset_full_load_in_progress_for_conn(
            log_pg, conn_id, db_engine, "full-load child timed out or copy stalled");
        clear_stale_copy_checkpoints_blocking_cdc(
            log_pg,
            conn_id,
            pipeline_defaults::kFullLoadCopyNoProgressMinutes,
            batch_id);
        log_write(log_pg, {
            .level = LogLevel::Warning,
            .component = "cdc_daemon",
            .message = "daemon full-load subprocess timed out; child terminated",
            .batch_id = batch_id,
            .conn_id = conn_id,
            .source_schema = std::nullopt,
            .source_table = std::nullopt,
            .context = {
                {"db_engine", db_engine},
                {"timeout_minutes", timeout_minutes},
                {"timeout_disabled", timeout_minutes <= 0},
                {"child_pid", static_cast<long long>(spawn.child_pid)},
                {"stderr_tail", stderr_tail},
                {"phase", "full_load"},
            },
        });
        if (outcome.exit_code == 0) {
            outcome.exit_code = 124;
        }
    } else if (outcome.exit_code != 0) {
        reset_full_load_in_progress_for_conn(
            log_pg,
            conn_id,
            db_engine,
            "full-load child exit_code=" + std::to_string(outcome.exit_code) +
                (stderr_tail.empty() ? "" : ("; stderr=" + stderr_tail.substr(0, 400))));
    }

    outcome.pending_after = count_full_load_pending(log_pg, conn_id, db_engine);
    outcome.tables_loaded = std::max(0, outcome.pending_tables - outcome.pending_after);

    const int pending_onboard = count_full_load_pending_onboard(log_pg, conn_id, db_engine);
    if (pending_onboard > 0) {
        if (!onboard_conn_after_full_load(cfg, log_pg, conn_id, db_engine, batch_id)) {
            if (outcome.exit_code == 0) {
                outcome.exit_code = 1;
            }
        }
    } else if (outcome.exit_code == 0 && outcome.pending_tables > 0) {
        outcome.exit_code = 1;
    }

    log_write(log_pg, {
        .level = outcome.exit_code == 0 ? LogLevel::Info : LogLevel::Warning,
        .component = "cdc_daemon",
        .message = outcome.exit_code == 0 ? "daemon full-load phase completed"
                                         : "daemon full-load phase completed with errors",
        .batch_id = batch_id,
        .conn_id = conn_id,
        .source_schema = std::nullopt,
        .source_table = std::nullopt,
        .context = {
            {"db_engine", db_engine},
            {"pending_tables", outcome.pending_tables},
            {"pending_after", outcome.pending_after},
            {"pending_onboard", pending_onboard},
            {"tables_loaded", outcome.tables_loaded},
            {"exit_code", outcome.exit_code},
            {"timed_out", spawn.timed_out},
            {"stderr_tail", stderr_tail},
            {"phase", "full_load"},
        },
    });

    // F07/C05 — durable notification channel for snapshot/full-load milestones.
    control_plane::notify(
        log_pg,
        "snapshot",
        outcome.exit_code == 0 ? "info" : "warning",
        outcome.exit_code == 0 ? "full-load completed" : "full-load completed with errors",
        "Daemon full-load phase finished",
        conn_id,
        std::nullopt,
        {
            {"db_engine", db_engine},
            {"tables_loaded", outcome.tables_loaded},
            {"pending_after", outcome.pending_after},
            {"exit_code", outcome.exit_code},
            {"batch_id", batch_id},
        });

    if (cfg.cdc.openlineage) {
        control_plane::emit_lineage(
            log_pg,
            outcome.exit_code == 0 ? "COMPLETE" : "FAIL",
            conn_id,
            std::nullopt,
            batch_id,
            nlohmann::json::array({{{"namespace", "datasync"}, {"name", conn_id}}}),
            nlohmann::json::array({{{"namespace", "datalake"}, {"name", db_engine}}}),
            {{"tables_loaded", outcome.tables_loaded}, {"exit_code", outcome.exit_code}});
    }

    return outcome;
}
