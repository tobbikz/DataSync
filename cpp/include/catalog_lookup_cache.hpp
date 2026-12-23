#pragma once

#include <string>

struct CatalogLookupRow {
    std::string conn_id;
    std::string source_database;
    std::string source_schema;
    std::string source_table;
    std::string db_engine;
};

/** Process-wide catalog_id cache. Misses and errors are not stored. Default TTL 60s. */
bool catalog_lookup_cache_get(long long catalog_id, CatalogLookupRow& out);
void catalog_lookup_cache_put(long long catalog_id, const CatalogLookupRow& row);
void catalog_lookup_cache_clear();
void catalog_lookup_cache_set_ttl_seconds(int seconds);
/** Same conn_id / non-empty table check used after a cache hit or catalog read. */
bool catalog_lookup_row_matches_conn(const CatalogLookupRow& row, const std::string& conn_id);
