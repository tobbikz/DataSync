#include "mariadb_schema.hpp"

#include "lake_columns.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

namespace {

std::string to_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::tolower(c); });
    return s;
}

bool is_hex_digit_char(char c) {
    return std::isxdigit(static_cast<unsigned char>(c)) != 0;
}

std::vector<std::uint8_t> bytea_repeated_x_escapes(const std::string& value) {
    std::vector<std::uint8_t> out;
    std::size_t i = 0;
    while (i + 3 < value.size() && value[i] == '\\' && (value[i + 1] == 'x' || value[i + 1] == 'X') &&
           is_hex_digit_char(value[i + 2]) && is_hex_digit_char(value[i + 3])) {
        char hex_pair[3] = {value[i + 2], value[i + 3], '\0'};
        out.push_back(static_cast<std::uint8_t>(std::strtoul(hex_pair, nullptr, 16)));
        i += 4;
    }
    if (!out.empty()) {
        return out;
    }
    return {};
}

std::vector<std::uint8_t> bytea_scan_embedded_x_escapes(const std::string& value) {
    std::vector<std::uint8_t> out;
    for (std::size_t i = 0; i + 3 < value.size(); ++i) {
        if (value[i] == '\\' && (value[i + 1] == 'x' || value[i + 1] == 'X') &&
            is_hex_digit_char(value[i + 2]) && is_hex_digit_char(value[i + 3])) {
            char hex_pair[3] = {value[i + 2], value[i + 3], '\0'};
            out.push_back(static_cast<std::uint8_t>(std::strtoul(hex_pair, nullptr, 16)));
            i += 3;
        }
    }
    return out;
}

std::string strip_binary_literal_prefix(std::string s) {
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) {
        s.erase(s.begin());
    }
    while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back()))) {
        s.pop_back();
    }
    const std::string lower = to_lower(s);
    if (lower.rfind("_binary", 0) == 0) {
        s = s.substr(7);
        while (!s.empty() && std::isspace(static_cast<unsigned char>(s.front()))) {
            s.erase(s.begin());
        }
    }
    if (s.size() >= 2 && s.front() == '\'' && s.back() == '\'') {
        std::string inner = s.substr(1, s.size() - 2);
        std::string unescaped;
        unescaped.reserve(inner.size());
        for (std::size_t i = 0; i < inner.size(); ++i) {
            if (inner[i] == '\'' && i + 1 < inner.size() && inner[i + 1] == '\'') {
                unescaped += '\'';
                ++i;
            } else {
                unescaped += inner[i];
            }
        }
        return unescaped;
    }
    if (s.size() >= 3 && (s[0] == 'X' || s[0] == 'x') && s[1] == '\'') {
        const auto close = s.rfind('\'');
        if (close != std::string::npos && close > 2) {
            return s.substr(2, close - 2);
        }
    }
    return s;
}

std::vector<std::uint8_t> bytea_payload_to_bytes(const std::string& value) {
    if (value.empty()) {
        return {};
    }
    const std::string normalized = strip_binary_literal_prefix(value);
    if (auto esc = bytea_repeated_x_escapes(normalized); !esc.empty()) {
        return esc;
    }
    if (auto embedded = bytea_scan_embedded_x_escapes(normalized); !embedded.empty()) {
        return embedded;
    }
    if (normalized.size() >= 2 && normalized[0] == '\\' && (normalized[1] == 'x' || normalized[1] == 'X')) {
        const std::string tail = normalized.substr(2);
        if (!tail.empty() && tail.size() % 2 == 0) {
            bool all_hex = true;
            for (char c : tail) {
                if (!is_hex_digit_char(c)) {
                    all_hex = false;
                    break;
                }
            }
            if (all_hex) {
                std::vector<std::uint8_t> out;
                out.reserve(tail.size() / 2);
                for (std::size_t i = 0; i + 1 < tail.size(); i += 2) {
                    char hex_pair[3] = {tail[i], tail[i + 1], '\0'};
                    out.push_back(static_cast<std::uint8_t>(std::strtoul(hex_pair, nullptr, 16)));
                }
                return out;
            }
        }
    }
    if (normalized.size() >= 2 && normalized.size() % 2 == 0) {
        bool all_hex = true;
        for (char c : normalized) {
            if (!is_hex_digit_char(c)) {
                all_hex = false;
                break;
            }
        }
        if (all_hex) {
            std::vector<std::uint8_t> out;
            out.reserve(normalized.size() / 2);
            for (std::size_t i = 0; i + 1 < normalized.size(); i += 2) {
                char hex_pair[3] = {normalized[i], normalized[i + 1], '\0'};
                out.push_back(static_cast<std::uint8_t>(std::strtoul(hex_pair, nullptr, 16)));
            }
            return out;
        }
    }
    return std::vector<std::uint8_t>(normalized.begin(), normalized.end());
}

}  // namespace

std::string pg_ident(const std::string& name) {
    std::string out = "\"";
    for (char c : name) {
        out += (c == '"') ? "\"\"" : std::string(1, c);
    }
    out += "\"";
    return out;
}

bool mariadb_is_text_like_mysql_type(const std::string& t) {
    return t.find("char") != std::string::npos || t.find("text") != std::string::npos ||
           t.find("enum") != std::string::npos || t.find("set") != std::string::npos;
}

std::string mariadb_to_pg_type(const std::string& mysql_type_raw) {
    const std::string t = to_lower(mysql_type_raw);
    if (t.find("bigint") != std::string::npos) {
        return t.find("unsigned") != std::string::npos ? "NUMERIC" : "BIGINT";
    }
    if (t.rfind("bit", 0) == 0) {
        const auto open = t.find('(');
        const auto close = t.find(')', open);
        if (open != std::string::npos && close != std::string::npos && close > open + 1) {
            const int bits = std::atoi(t.substr(open + 1, close - open - 1).c_str());
            if (bits == 1) {
                return "BOOLEAN";
            }
            if (bits > 1) {
                return "BIT(" + std::to_string(bits) + ")";
            }
        }
        return "BOOLEAN";
    }
    if (t.find("int") != std::string::npos) {
        const bool is_unsigned = t.find("unsigned") != std::string::npos;
        if (t.find("tinyint") != std::string::npos) {
            return "SMALLINT";
        }
        if (t.find("smallint") != std::string::npos) {
            return is_unsigned ? "INTEGER" : "SMALLINT";
        }
        if (t.find("mediumint") != std::string::npos) {
            return "INTEGER";
        }
        if (t == "int" || t.rfind("int(", 0) == 0 || t.find("integer") != std::string::npos) {
            // Signed MariaDB INT stores -1 as 0xFFFFFFFF in binlog; lake must use BIGINT.
            (void)is_unsigned;
            return "BIGINT";
        }
        return "NUMERIC";
    }
    if (t.find("decimal") != std::string::npos || t.find("numeric") != std::string::npos) {
        return "DECIMAL";
    }
    if (t.find("double") != std::string::npos) {
        return "DOUBLE PRECISION";
    }
    if (t.find("float") != std::string::npos) {
        return "REAL";
    }
    if (t.find("datetime") != std::string::npos || t.find("timestamp") != std::string::npos) {
        return "TIMESTAMPTZ";  // lake stores instants in UTC
    }
    if (t.find("date") != std::string::npos && t.find("datetime") == std::string::npos) {
        return "DATE";
    }
    if (t.find("time") != std::string::npos && t.find("timestamp") == std::string::npos) {
        return "TIME";
    }
    if (t.find("blob") != std::string::npos || t.find("binary") != std::string::npos) {
        return "BYTEA";
    }
    if (t.find("json") != std::string::npos) {
        return "JSONB";
    }
    return "TEXT";
}

std::string mariadb_lake_pg_type(const std::string& column_name, const std::string& mysql_type_raw) {
    (void)column_name;
    return mariadb_to_pg_type(mysql_type_raw);
}

std::string sanitize_mariadb_text_for_pg(const std::string& in) {
    if (in.find('\0') == std::string::npos) {
        return sanitize_utf8_for_json(in);
    }
    std::string out;
    out.reserve(in.size());
    for (char c : in) {
        if (c != '\0') {
            out.push_back(c);
        }
    }
    return sanitize_utf8_for_json(out);
}

std::string mariadb_binary_cell_to_json_hex(const std::string& binlog_cell) {
    const auto bytes = bytea_payload_to_bytes(binlog_cell);
    static const char hex[] = "0123456789abcdef";
    std::string out = "\\x";
    out.reserve(2 + bytes.size() * 2);
    for (std::uint8_t b : bytes) {
        out.push_back(hex[b >> 4]);
        out.push_back(hex[b & 0x0f]);
    }
    return out;
}

std::string sanitize_utf8_for_json(const std::string& in) {
    std::string out;
    out.reserve(in.size());
    for (std::size_t i = 0; i < in.size();) {
        const unsigned char c = static_cast<unsigned char>(in[i]);
        if (c == 0x00) {
            ++i;
            continue;
        }
        if (c < 0x80) {
            out.push_back(static_cast<char>(c));
            ++i;
            continue;
        }
        std::size_t len = 0;
        if ((c & 0xE0) == 0xC0) {
            if (c < 0xC2) {
                out.push_back('?');
                ++i;
                continue;
            }
            len = 2;
        } else if ((c & 0xF0) == 0xE0) {
            len = 3;
        } else if ((c & 0xF8) == 0xF0) {
            len = 4;
        } else {
            out.push_back('?');
            ++i;
            continue;
        }
        if (i + len > in.size()) {
            out.push_back('?');
            ++i;
            continue;
        }
        bool valid = true;
        for (std::size_t j = 1; j < len; ++j) {
            const unsigned char cc = static_cast<unsigned char>(in[i + j]);
            if ((cc & 0xC0) != 0x80) {
                valid = false;
                break;
            }
        }
        if (valid && len == 3 && c == 0xED && (in[i + 1] & 0xA0) == 0xA0) {
            valid = false;
        }
        if (valid && len == 4) {
            const unsigned char c2 = static_cast<unsigned char>(in[i + 1]);
            if (c == 0xF0 && c2 < 0x90) valid = false;
            else if (c == 0xF4 && c2 > 0x8F) valid = false;
        }
        if (!valid) {
            out.push_back('?');
            ++i;
            continue;
        }
        out.append(in, i, len);
        i += len;
    }
    return out;
}

std::string mariadb_not_null_copy_default(const MariaDbColumn& col) {
    const std::string& t = col.pg_type;
    if (t == "DATE") {
        return "1970-01-01";
    }
    if (t == "TIMESTAMPTZ") {
        return "1970-01-01 00:00:00+00";
    }
    if (t == "TIMESTAMP") {
        return "1970-01-01 00:00:00";
    }
    if (t == "TIME") {
        return "00:00:00";
    }
    if (t == "BOOLEAN") {
        return "f";
    }
    if (t == "JSONB") {
        return "{}";
    }
    if (t == "BIGINT" || t == "INTEGER" || t == "SMALLINT") {
        return "0";
    }
    if (t == "NUMERIC" || t == "DECIMAL" || t == "DOUBLE PRECISION" || t == "REAL") {
        return "0";
    }
    static std::atomic<std::uint64_t> seq{1};
    const std::uint64_t n = seq.fetch_add(1, std::memory_order_relaxed);
    if (col.is_pk) {
        std::ostringstream oss;
        oss << "00000000-0000-4000-8000-" << std::hex << std::setw(12) << std::setfill('0')
            << (n & 0xffffffffffffULL);
        return oss.str();
    }
    return "__missing__" + std::to_string(n);
}

std::string mariadb_bytea_to_copy_csv(const char* data, std::size_t len) {
    static const char hex[] = "0123456789abcdef";
    std::string hex_payload;
    hex_payload.reserve(2 + len * 2);
    hex_payload += "\\x";
    for (std::size_t i = 0; i < len; ++i) {
        const unsigned char b = static_cast<unsigned char>(data[i]);
        hex_payload.push_back(hex[b >> 4]);
        hex_payload.push_back(hex[b & 0x0f]);
    }
    std::string out = "\"";
    for (char c : hex_payload) {
        out += (c == '"') ? "\"\"" : std::string(1, c);
    }
    out += "\"";
    return out;
}

std::string mariadb_bytea_to_copy_csv(const std::string& value) {
    const auto bytes = bytea_payload_to_bytes(value);
    return mariadb_bytea_to_copy_csv(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}

std::string mariadb_bytea_to_sql_literal(const std::string& value) {
    const auto bytes = bytea_payload_to_bytes(value);
    static const char hex[] = "0123456789abcdef";
    std::string out = "'\\x";
    for (std::uint8_t b : bytes) {
        out.push_back(hex[b >> 4]);
        out.push_back(hex[b & 0x0f]);
    }
    out += "'::bytea";
    return out;
}

std::string mysql_escape_literal(MYSQL* mysql, const std::string& value) {
    std::string out(value.size() * 2 + 3, '\'');
    const unsigned long len = mysql_real_escape_string(mysql, out.data() + 1, value.c_str(), static_cast<unsigned long>(value.size()));
    out.resize(len + 2);
    out[0] = '\'';
    out[len + 1] = '\'';
    return out;
}

std::vector<MariaDbColumn> fetch_mariadb_columns(MYSQL* mysql, const std::string& schema, const std::string& table) {
    const std::string sql =
        "SELECT column_name, column_type, column_key, is_nullable FROM information_schema.columns "
        "WHERE table_schema=" +
        mysql_escape_literal(mysql, schema) + " AND table_name=" + mysql_escape_literal(mysql, table) +
        " ORDER BY ordinal_position";

    if (mysql_query(mysql, sql.c_str()) != 0) {
        throw std::runtime_error(std::string("schema read failed: ") + mysql_error(mysql));
    }

    MYSQL_RES* res = mysql_store_result(mysql);
    if (!res) {
        throw std::runtime_error(std::string("schema store_result failed: ") + mysql_error(mysql));
    }

    std::vector<MariaDbColumn> cols;
    MYSQL_ROW row;
    while ((row = mysql_fetch_row(res)) != nullptr) {
        if (!row[0] || !row[1]) {
            continue;
        }
        MariaDbColumn col;
        col.name = row[0];
        col.mysql_type = row[1];
        col.is_pk = row[2] && std::string(row[2]) == "PRI";
        col.is_nullable = !(row[3] && std::string(row[3]) == "NO");
        col.pg_type = mariadb_lake_pg_type(col.name, col.mysql_type);
        cols.push_back(std::move(col));
    }
    mysql_free_result(res);
    if (cols.empty()) {
        throw std::runtime_error("no columns found in source table");
    }
    return cols;
}

void merge_lake_column_nullability(
    PGconn* pg,
    const std::string& schema,
    const std::string& table,
    std::vector<MariaDbColumn>& cols) {
    if (!pg_lake_table_exists(pg, schema, table)) {
        return;
    }
    const char* vals[] = {schema.c_str(), table.c_str()};
    PGresult* res = PQexecParams(
        pg,
        R"(
        SELECT a.attname,
               NOT bool_or(a.attnotnull) AS is_nullable
        FROM pg_namespace n
        JOIN pg_class c ON c.relnamespace = n.oid
        JOIN pg_attribute a ON a.attrelid = c.oid
        WHERE n.nspname = $1
          AND (c.relname = $2 OR c.relname LIKE $2 || '[_]%')
          AND c.relkind IN ('r', 'p')
          AND a.attnum > 0
          AND NOT a.attisdropped
        GROUP BY a.attname
        )",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    if (!res || PQresultStatus(res) != PGRES_TUPLES_OK) {
        if (res) {
            PQclear(res);
        }
        return;
    }
    std::unordered_map<std::string, bool> lake_nullable;
    for (int i = 0; i < PQntuples(res); ++i) {
        const std::string name = PQgetvalue(res, i, 0);
        const bool nullable = PQgetvalue(res, i, 1) && std::string(PQgetvalue(res, i, 1)) == "t";
        lake_nullable[name] = nullable;
    }
    PQclear(res);
    for (auto& col : cols) {
        const auto it = lake_nullable.find(col.name);
        if (it != lake_nullable.end()) {
            col.is_nullable = col.is_nullable && it->second;
        }
        if (col.is_pk) {
            col.is_nullable = false;
        }
    }
}

void ensure_lake_table_base(
    PGconn* pg,
    const std::string& schema,
    const std::string& table,
    const std::vector<MariaDbColumn>& cols,
    int partition_months_ahead) {
    pg_exec(pg, "CREATE SCHEMA IF NOT EXISTS " + pg_ident(schema));
    drop_lake_table_if_not_partitioned(pg, schema, table);

    std::vector<std::string> col_defs;
    std::vector<std::string> pk_cols;
    for (const auto& col : cols) {
        col_defs.push_back(pg_ident(col.name) + " " + col.pg_type + (col.is_pk ? " NOT NULL" : " NULL"));
        if (col.is_pk) {
            pk_cols.push_back(pg_ident(col.name));
        }
    }
    col_defs.push_back(pg_ident(lake_columns::kLoadTimestamp) + " TIMESTAMPTZ NOT NULL DEFAULT NOW()");
    col_defs.push_back(pg_ident(lake_columns::kLoadDate) + " DATE DEFAULT CURRENT_DATE");
    col_defs.push_back(pg_ident(lake_columns::kSourceSystem) + " VARCHAR(50) DEFAULT 'MariaDB'");
    col_defs.push_back(pg_ident(lake_columns::kSnapshotId) + " TEXT");

    std::string create = "CREATE TABLE IF NOT EXISTS " + pg_ident(schema) + "." + pg_ident(table) + " (\n  ";
    for (std::size_t i = 0; i < col_defs.size(); ++i) {
        if (i) {
            create += ",\n  ";
        }
        create += col_defs[i];
    }
    if (!pk_cols.empty()) {
        create += ",\n  PRIMARY KEY (";
        for (std::size_t i = 0; i < pk_cols.size(); ++i) {
            if (i) {
                create += ", ";
            }
            create += pk_cols[i];
        }
        create += ", " + pg_ident(lake_columns::kLoadTimestamp);
        create += ")";
    }
    create += "\n) PARTITION BY RANGE (" + pg_ident(lake_columns::kPartitionColumn) + ")";
    pg_exec(pg, create);

    const std::string months = std::to_string(std::max(1, partition_months_ahead));
    const char* part_vals[] = {schema.c_str(), table.c_str(), months.c_str()};
    pg_exec_params_simple(
        pg,
        "SELECT lake.ensure_monthly_partitions($1::text, $2::text, $3::integer)",
        3,
        part_vals);
}

void truncate_lake_table(PGconn* pg, const std::string& schema, const std::string& table) {
    pg_exec(pg, "TRUNCATE TABLE " + pg_ident(schema) + "." + pg_ident(table) + " RESTART IDENTITY CASCADE");
}

std::string lake_column_data_type(PGconn* pg, const std::string& schema, const std::string& table, const std::string& column) {
    const char* vals[] = {schema.c_str(), table.c_str(), column.c_str()};
    PGresult* res = PQexecParams(
        pg,
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 AND lower(column_name) = lower($3)",
        3,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    std::string result;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        result = PQgetvalue(res, 0, 0);
    }
    if (res) {
        PQclear(res);
    }
    return result;
}

LakeTypeMigration migrate_lake_table_schema(
    PGconn* pg,
    const std::string& schema,
    const std::string& table,
    const std::vector<MariaDbColumn>& cols) {
    LakeTypeMigration migration;
    if (!pg_lake_table_exists(pg, schema, table)) {
        return migration;
    }
    for (const auto& col : cols) {
        const std::string existing = lake_column_data_type(pg, schema, table, col.name);
        if (existing.empty()) {
            continue;
        }
        std::string lake_col = col.name;
        {
            const char* name_vals[] = {schema.c_str(), table.c_str(), col.name.c_str()};
            PGresult* name_res = PQexecParams(
                pg,
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = $1 AND table_name = $2 AND lower(column_name) = lower($3) LIMIT 1",
                3,
                nullptr,
                name_vals,
                nullptr,
                nullptr,
                0);
            if (name_res && PQresultStatus(name_res) == PGRES_TUPLES_OK && PQntuples(name_res) > 0) {
                lake_col = PQgetvalue(name_res, 0, 0);
            }
            if (name_res) {
                PQclear(name_res);
            }
        }
        std::string desired = to_lower(col.pg_type);
        if (desired == "timestamptz") {
            desired = "timestamp with time zone";
        } else if (desired == "time") {
            desired = "time without time zone";
        } else if (desired == "decimal" || desired == "numeric") {
            desired = "numeric";
        } else if (desired == "boolean") {
            desired = "boolean";
        } else if (desired == "double precision") {
            desired = "double precision";
        }
        if (existing != desired) {
            const std::string fq = pg_ident(schema) + "." + pg_ident(table);
            const std::string alter_sql =
                "ALTER TABLE " + fq +
                " ALTER COLUMN " + pg_ident(lake_col) +
                " TYPE " + desired +
                " USING " + pg_ident(lake_col) + "::" + desired;
            try {
                pg_exec(pg, alter_sql);
                migration.columns_migrated += 1;
                migration.migrated_columns.push_back(col.name);
            } catch (const std::exception& ex) {
                // Existing rows that do not fit the new type. Dropping the table here would
                // destroy the mirror over a type change, so the column keeps its old type and
                // the caller reloads: on a truncated table the same ALTER cannot fail.
                if (!migration.failed()) {
                    migration.failed_column = col.name;
                    migration.from_type = existing;
                    migration.to_type = desired;
                    migration.error = ex.what();
                }
            }
        }
    }
    return migration;
}

void widen_lake_integer_column_to_bigint(
    PGconn* pg,
    const std::string& schema,
    const std::string& table,
    const std::string& column) {
    if (!pg_lake_table_exists(pg, schema, table)) {
        return;
    }
    const std::string current = lake_column_data_type(pg, schema, table, column);
    if (current.empty() || current == "bigint") {
        return;
    }
    if (current != "integer" && current != "smallint") {
        return;
    }
    const std::string fq = pg_ident(schema) + "." + pg_ident(table);
    const std::string ident = pg_ident(column);
    pg_exec(
        pg,
        "ALTER TABLE " + fq + " ALTER COLUMN " + ident + " TYPE bigint USING " + ident + "::bigint");
}

bool pg_lake_table_exists(PGconn* pg, const std::string& schema, const std::string& table) {
    const char* vals[] = {schema.c_str(), table.c_str()};
    PGresult* res = PQexecParams(
        pg,
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = $1 AND table_name = $2 LIMIT 1",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    const bool ok = res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0;
    if (res) {
        PQclear(res);
    }
    return ok;
}

bool pg_lake_table_is_partitioned(PGconn* pg, const std::string& schema, const std::string& table) {
    const char* vals[] = {schema.c_str(), table.c_str()};
    PGresult* res = PQexecParams(
        pg,
        R"(SELECT c.relkind = 'p'
           FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = $1 AND c.relname = $2)",
        2,
        nullptr,
        vals,
        nullptr,
        nullptr,
        0);
    bool partitioned = false;
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
        partitioned = PQgetvalue(res, 0, 0)[0] == 't';
    }
    if (res) {
        PQclear(res);
    }
    return partitioned;
}

void drop_lake_table_if_not_partitioned(PGconn* pg, const std::string& schema, const std::string& table) {
    if (!pg_lake_table_exists(pg, schema, table)) {
        return;
    }
    if (pg_lake_table_is_partitioned(pg, schema, table)) {
        return;
    }
    const std::string fq = pg_ident(schema) + "." + pg_ident(table);
    pg_exec(pg, "DROP TABLE " + fq + " CASCADE");
}
