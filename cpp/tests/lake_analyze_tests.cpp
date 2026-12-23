#include "lake_analyze.hpp"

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
    EXPECT(lake_analyze_sql("sales", "orders") == "ANALYZE \"sales\".\"orders\"");
    EXPECT(
        lake_analyze_sql("Sa\"les", "or\"ders") == "ANALYZE \"Sa\"\"les\".\"or\"\"ders\"");
    EXPECT(
        lake_analyze_sql("communication_service", "messages", {"id", "created_at"}) ==
        "ANALYZE \"communication_service\".\"messages\" (\"id\", \"created_at\")");
    EXPECT(
        lake_analyze_sql("s", "t", {"we\"ird"}) == "ANALYZE \"s\".\"t\" (\"we\"\"ird\")");

    const std::string candidates = lake_analyze_parent_candidates_sql();
    EXPECT(candidates.find("relkind = 'p'") != std::string::npos);
    EXPECT(candidates.find("MAINTAIN") != std::string::npos);
    EXPECT(candidates.find("pg_statistic") != std::string::npos);
    EXPECT(candidates.find("last_analyze") != std::string::npos);
    EXPECT(candidates.find("pg_partition_tree") != std::string::npos);
    EXPECT(candidates.find("ANALYZE ONLY") == std::string::npos);

    if (g_failures) {
        std::cerr << g_failures << " failure(s)\n";
        return 1;
    }
    std::cout << "lake_analyze_tests OK\n";
    return 0;
}
