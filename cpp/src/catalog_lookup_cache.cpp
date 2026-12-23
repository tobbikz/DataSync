#include "catalog_lookup_cache.hpp"

#include <chrono>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>

namespace {

struct CacheEntry {
    CatalogLookupRow row;
    std::chrono::steady_clock::time_point expires_at;
};

std::shared_mutex g_mu;
std::unordered_map<long long, CacheEntry> g_cache;
int g_ttl_seconds = 60;

}  // namespace

bool catalog_lookup_cache_get(long long catalog_id, CatalogLookupRow& out) {
    const auto now = std::chrono::steady_clock::now();
    {
        std::shared_lock lock(g_mu);
        const auto it = g_cache.find(catalog_id);
        if (it == g_cache.end() || now >= it->second.expires_at) {
            return false;
        }
        out = it->second.row;
        return true;
    }
}

void catalog_lookup_cache_put(long long catalog_id, const CatalogLookupRow& row) {
    CacheEntry entry;
    entry.row = row;
    entry.expires_at = std::chrono::steady_clock::now() + std::chrono::seconds(g_ttl_seconds);
    std::unique_lock lock(g_mu);
    g_cache[catalog_id] = std::move(entry);
}

void catalog_lookup_cache_clear() {
    std::unique_lock lock(g_mu);
    g_cache.clear();
}

void catalog_lookup_cache_set_ttl_seconds(int seconds) {
    std::unique_lock lock(g_mu);
    g_ttl_seconds = seconds;
    g_cache.clear();
}

bool catalog_lookup_row_matches_conn(const CatalogLookupRow& row, const std::string& conn_id) {
    return row.conn_id == conn_id && !row.source_table.empty();
}
