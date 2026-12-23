#include "apply_dedup_partitions.hpp"
#include "control_plane.hpp"
#include "pg_array_literal.hpp"

#include <libpq-fe.h>

#include <cstdlib>
#include <iostream>
#include <string>
#include <utility>
#include <vector>

static int g_failures = 0;

#define EXPECT(cond)                                                                 \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ << " " #cond << '\n'; \
            ++g_failures;                                                            \
        }                                                                            \
    } while (0)

namespace {

bool exec_ok(PGconn* pg, const char* sql) {
    PGresult* res = PQexec(pg, sql);
    const bool ok = res && (PQresultStatus(res) == PGRES_COMMAND_OK || PQresultStatus(res) == PGRES_TUPLES_OK);
    if (!ok) {
        std::cerr << "SQL failed: " << (res ? PQresultErrorMessage(res) : PQerrorMessage(pg)) << "\n"
                  << sql << "\n";
        ++g_failures;
    }
    if (res) {
        PQclear(res);
    }
    return ok;
}

std::string scalar(PGconn* pg, const char* sql) {
    PGresult* res = PQexec(pg, sql);
    std::string out;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        out = PQgetvalue(res, 0, 0);
    } else {
        std::cerr << "scalar failed: " << (res ? PQresultErrorMessage(res) : PQerrorMessage(pg)) << "\n";
        ++g_failures;
    }
    if (res) {
        PQclear(res);
    }
    return out;
}

void reset_schema(PGconn* pg) {
    exec_ok(pg, "DROP SCHEMA IF EXISTS cdc_catalog CASCADE");
    exec_ok(pg, "CREATE SCHEMA cdc_catalog");
}

void create_old_heap(PGconn* pg) {
    reset_schema(pg);
    exec_ok(
        pg,
        "CREATE TABLE cdc_catalog.apply_dedup ("
        " catalog_id bigint NOT NULL,"
        " event_id text NOT NULL,"
        " applied_at timestamptz NOT NULL DEFAULT now(),"
        " batch_id text,"
        " PRIMARY KEY (catalog_id, event_id))");
    exec_ok(pg, "CREATE INDEX apply_dedup_applied_idx ON cdc_catalog.apply_dedup (applied_at)");
}

void create_new_partitioned(PGconn* pg) {
    reset_schema(pg);
    exec_ok(
        pg,
        "CREATE TABLE cdc_catalog.apply_dedup ("
        " catalog_id bigint NOT NULL,"
        " event_id text NOT NULL,"
        " applied_at timestamptz NOT NULL DEFAULT now(),"
        " batch_id text,"
        " PRIMARY KEY (catalog_id, event_id, applied_at)"
        ") PARTITION BY RANGE (applied_at)");
    exec_ok(pg, "CREATE TABLE cdc_catalog.apply_dedup_default PARTITION OF cdc_catalog.apply_dedup DEFAULT");
    maintain_apply_dedup_partitions(pg);
}

void exercise_batch(PGconn* pg, const char* layout) {
    const std::vector<std::pair<long long, std::string>> keys = {
        {1, "plain"},
        {1, "a\"b"},
        {1, "a\\b"},
        {1, "a,b"},
        {1, "a{b}"},
        {1, ""},
        {2, "missing"},
    };
    auto seen = control_plane::apply_events_already_seen_batch(pg, keys);
    EXPECT(seen.size() == keys.size());
    for (char flag : seen) {
        EXPECT(flag == 0);
    }

    control_plane::claim_apply_events_batch(pg, keys, "batch-1");
    seen = control_plane::apply_events_already_seen_batch(pg, keys);
    EXPECT(seen.size() == keys.size());
    for (std::size_t i = 0; i < seen.size(); ++i) {
        if (keys[i].second.empty()) {
            EXPECT(seen[i] == 0);
        } else {
            EXPECT(seen[i] == 1);
        }
    }

    control_plane::claim_apply_events_batch(pg, keys, "batch-2");
    const std::string n = scalar(pg, "SELECT count(*) FROM cdc_catalog.apply_dedup WHERE catalog_id = 1");
    // Heap PK is (catalog_id, event_id), so a second claim is a no-op. Partitioned PK
    // includes applied_at, so a later claim can insert another row; lookup still sees it.
    if (std::string(layout) == "old heap") {
        EXPECT(n == "5");
    } else {
        EXPECT(std::atoi(n.c_str()) >= 5);
    }
    const auto seen_again = control_plane::apply_events_already_seen_batch(pg, keys);
    for (std::size_t i = 0; i < seen_again.size(); ++i) {
        if (keys[i].second.empty()) {
            EXPECT(seen_again[i] == 0);
        } else {
            EXPECT(seen_again[i] == 1);
        }
    }
    std::cout << "batch lookup/claim OK on " << layout << "\n";
}

}  // namespace

int main() {
    const char* conninfo = std::getenv("DATASYNC_TEST_PG");
    if (!conninfo || !conninfo[0]) {
        std::cerr << "DATASYNC_TEST_PG is required\n";
        return 1;
    }
    PGconn* pg = PQconnectdb(conninfo);
    if (!pg || PQstatus(pg) != CONNECTION_OK) {
        std::cerr << "connect failed: " << (pg ? PQerrorMessage(pg) : "null") << "\n";
        return 1;
    }

    create_old_heap(pg);
    EXPECT(scalar(pg, "SELECT relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                      " WHERE n.nspname='cdc_catalog' AND c.relname='apply_dedup'")
           == "r");
    maintain_apply_dedup_partitions(pg);
    EXPECT(scalar(pg, "SELECT relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                      " WHERE n.nspname='cdc_catalog' AND c.relname='apply_dedup'")
           == "r");
    exercise_batch(pg, "old heap");

    create_new_partitioned(pg);
    EXPECT(scalar(pg, "SELECT relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
                      " WHERE n.nspname='cdc_catalog' AND c.relname='apply_dedup'")
           == "p");
    const std::string parts = scalar(
        pg,
        "SELECT count(*) FROM pg_inherits i"
        " JOIN pg_class c ON c.oid = i.inhrelid"
        " JOIN pg_class p ON p.oid = i.inhparent"
        " WHERE p.relname = 'apply_dedup' AND c.relname LIKE 'apply_dedup_p%'");
    EXPECT(parts == "4");
    exercise_batch(pg, "partitioned");

    exec_ok(
        pg,
        "CREATE TABLE cdc_catalog.apply_dedup_p20000101 PARTITION OF cdc_catalog.apply_dedup"
        " FOR VALUES FROM ('2000-01-01 00:00:00+00') TO ('2000-01-02 00:00:00+00')");
    exec_ok(
        pg,
        "INSERT INTO cdc_catalog.apply_dedup (catalog_id, event_id, applied_at, batch_id)"
        " VALUES (9, 'old-default', now() - interval '10 days', 'x')");
    maintain_apply_dedup_partitions(pg);
    EXPECT(scalar(pg, "SELECT to_regclass('cdc_catalog.apply_dedup_p20000101') IS NULL") == "t");
    EXPECT(scalar(pg, "SELECT count(*) FROM cdc_catalog.apply_dedup WHERE event_id = 'old-default'") == "0");

    PQfinish(pg);
    if (g_failures) {
        std::cerr << g_failures << " failure(s)\n";
        return 1;
    }
    std::cout << "apply_dedup_pg_tests OK\n";
    return 0;
}
