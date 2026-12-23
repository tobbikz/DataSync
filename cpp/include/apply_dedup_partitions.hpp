#pragma once

#include <libpq-fe.h>

#include <string>

struct UtcDayBound {
    int year{0};
    int month{0};
    int day{0};
    std::string partition_name;
    std::string from_utc;
    std::string to_utc;
};

/** Civil UTC date plus day offset (handles month/year rollover, including leap days). */
UtcDayBound utc_day_bound(int year, int month, int day, int day_offset = 0);

/**
 * Create upcoming daily partitions, drop those past retention, prune DEFAULT.
 * No-op with a Warning if apply_dedup is still a regular table.
 * Failures log a Warning and return; never throw / never stop the daemon.
 */
void maintain_apply_dedup_partitions(PGconn* pg);
