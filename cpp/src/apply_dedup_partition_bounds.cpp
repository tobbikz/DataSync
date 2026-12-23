#include "apply_dedup_partitions.hpp"

#include <cstdio>

namespace {

bool leap_year(int year) {
    return (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
}

int days_in_month(int year, int month) {
    static const int kDays[] = {0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    if (month == 2 && leap_year(year)) {
        return 29;
    }
    if (month < 1 || month > 12) {
        return 0;
    }
    return kDays[month];
}

void add_days(int& year, int& month, int& day, int offset) {
    day += offset;
    while (day > days_in_month(year, month)) {
        day -= days_in_month(year, month);
        month += 1;
        if (month > 12) {
            month = 1;
            year += 1;
        }
    }
    while (day < 1) {
        month -= 1;
        if (month < 1) {
            month = 12;
            year -= 1;
        }
        day += days_in_month(year, month);
    }
}

std::string ymd(int year, int month, int day) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%04d-%02d-%02d", year, month, day);
    return buf;
}

std::string ymd_compact(int year, int month, int day) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%04d%02d%02d", year, month, day);
    return buf;
}

}  // namespace

UtcDayBound utc_day_bound(int year, int month, int day, int day_offset) {
    add_days(year, month, day, day_offset);
    UtcDayBound out;
    out.year = year;
    out.month = month;
    out.day = day;
    out.partition_name = "apply_dedup_p" + ymd_compact(year, month, day);
    out.from_utc = ymd(year, month, day) + " 00:00:00+00";
    int ny = year;
    int nm = month;
    int nd = day;
    add_days(ny, nm, nd, 1);
    out.to_utc = ymd(ny, nm, nd) + " 00:00:00+00";
    return out;
}
