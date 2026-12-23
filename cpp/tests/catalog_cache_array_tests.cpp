#include "catalog_lookup_cache.hpp"
#include "pg_array_literal.hpp"

#include <iostream>
#include <string>
#include <vector>

static int g_failures = 0;

#define EXPECT(cond)                                                                 \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ << " " #cond << '\n'; \
            ++g_failures;                                                            \
        }                                                                            \
    } while (0)

int main() {
    catalog_lookup_cache_clear();
    catalog_lookup_cache_set_ttl_seconds(60);

    CatalogLookupRow row;
    row.conn_id = "sales";
    row.source_database = "crm";
    row.source_schema = "public";
    row.source_table = "orders";
    row.db_engine = "mariadb";
    catalog_lookup_cache_put(42, row);

    CatalogLookupRow got;
    EXPECT(catalog_lookup_cache_get(42, got));
    EXPECT(got.conn_id == "sales");
    EXPECT(got.source_table == "orders");
    EXPECT(catalog_lookup_row_matches_conn(got, "sales"));
    EXPECT(!catalog_lookup_row_matches_conn(got, "other"));

    CatalogLookupRow miss;
    EXPECT(!catalog_lookup_cache_get(99, miss));

    catalog_lookup_cache_set_ttl_seconds(0);
    catalog_lookup_cache_put(42, row);
    CatalogLookupRow expired;
    EXPECT(!catalog_lookup_cache_get(42, expired));

    catalog_lookup_cache_set_ttl_seconds(60);
    catalog_lookup_cache_clear();

    EXPECT(pg_bigint_array_literal({}) == "{}");
    EXPECT(pg_text_array_literal({}) == "{}");
    EXPECT(pg_bigint_array_literal({1, 2, 3}) == "{1,2,3}");
    EXPECT(pg_text_array_literal({"plain"}) == "{plain}");
    EXPECT(pg_text_array_literal({"a\"b"}) == "{\"a\\\"b\"}");
    EXPECT(pg_text_array_literal({"a\\b"}) == "{\"a\\\\b\"}");
    EXPECT(pg_text_array_literal({"a,b"}) == "{\"a,b\"}");
    EXPECT(pg_text_array_literal({"a{b}"}) == "{\"a{b}\"}");
    EXPECT(pg_text_array_literal({""}) == "{\"\"}");
    EXPECT(
        pg_text_array_literal({"ok", "x,y", "q\"z"}) == "{ok,\"x,y\",\"q\\\"z\"}");

    if (g_failures) {
        std::cerr << g_failures << " failure(s)\n";
        return 1;
    }
    std::cout << "catalog_cache_array_tests OK\n";
    return 0;
}
