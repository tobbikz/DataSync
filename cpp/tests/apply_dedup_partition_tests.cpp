#include "apply_dedup_partitions.hpp"

#include <iostream>
#include <string>

static int g_failures = 0;

#define EXPECT(cond)                                                                 \
    do {                                                                             \
        if (!(cond)) {                                                               \
            std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ << " " #cond << '\n'; \
            ++g_failures;                                                            \
        }                                                                            \
    } while (0)

int main() {
    const UtcDayBound d = utc_day_bound(2026, 12, 23);
    EXPECT(d.partition_name == "apply_dedup_p20261223");
    EXPECT(d.from_utc == "2026-12-23 00:00:00+00");
    EXPECT(d.to_utc == "2026-12-24 00:00:00+00");

    const UtcDayBound nye = utc_day_bound(2026, 12, 31, 1);
    EXPECT(nye.partition_name == "apply_dedup_p20270101");
    EXPECT(nye.from_utc == "2027-01-01 00:00:00+00");
    EXPECT(nye.to_utc == "2027-01-02 00:00:00+00");

    const UtcDayBound leap = utc_day_bound(2024, 2, 28, 1);
    EXPECT(leap.partition_name == "apply_dedup_p20240229");
    EXPECT(leap.from_utc == "2024-02-29 00:00:00+00");
    EXPECT(leap.to_utc == "2024-03-01 00:00:00+00");

    const UtcDayBound ahead = utc_day_bound(2026, 12, 23, 3);
    EXPECT(ahead.partition_name == "apply_dedup_p20261226");
    EXPECT(ahead.from_utc == "2026-12-26 00:00:00+00");
    EXPECT(ahead.to_utc == "2026-12-27 00:00:00+00");

    const UtcDayBound yesterday = utc_day_bound(2026, 1, 1, -1);
    EXPECT(yesterday.partition_name == "apply_dedup_p20251231");
    EXPECT(yesterday.from_utc == "2025-12-31 00:00:00+00");
    EXPECT(yesterday.to_utc == "2026-01-01 00:00:00+00");

    if (g_failures) {
        std::cerr << g_failures << " failure(s)\n";
        return 1;
    }
    std::cout << "apply_dedup_partition_tests OK\n";
    return 0;
}
