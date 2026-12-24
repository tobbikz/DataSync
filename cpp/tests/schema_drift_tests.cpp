#include "schema_drift.hpp"
#include "test_assert.hpp"

int main() {
    expect_true(ident_iequal("JOB_DATA", "job_data"), "mixed-case identifiers match");
    expect_true(find_ident_ci({"sched_name", "JOB_DATA"}, "job_data") == "JOB_DATA", "lake spelling wins");
    expect_true(find_ident_ci({"REPEAT_COUNT"}, "repeat_count") == "REPEAT_COUNT", "upper lake column");

    const auto same_case = plan_schema_drift(
        {"sched_name", "job_data"}, {"sched_name", "JOB_DATA"}, {"sched_name"});
    expect_true(same_case.added.empty(), "case-only names are not adds");
    expect_true(same_case.removed.empty(), "case-only names are not drops");
    expect_true(!same_case.ambiguous, "case-only names are not a rename");

    const auto added = plan_schema_drift({"id", "bookId"}, {"id"}, {"id"});
    expect_eq_int(static_cast<int>(added.added.size()), 1, "new source column is added");

    expect_true(
        quarantine_reason_is_schema_cascade(
            "COPY start failed: ERROR:  column \"job_data\" of relation \"cdc_stg_casino_qrtz_job_details\" does not exist"),
        "missing staging column is schema cascade");
    expect_true(
        quarantine_reason_is_schema_cascade(
            "PostgreSQL exec failed: ERROR:  column \"bookId\" is of type bigint but expression is of type text"),
        "type mismatch is schema cascade");
    expect_true(
        quarantine_reason_is_schema_cascade(
            "apply_table_batch: lake table has no primary key; refusing blind append COPY"),
        "missing PK is schema cascade");
    expect_true(
        !quarantine_reason_is_schema_cascade("dead-letter isolation gave up"),
        "data-quality quarantine stays");

    return 0;
}
