#include "kafka_apply_detail.hpp"

#include "catalog_lookup_cache.hpp"
#include "mongo_lake.hpp"
#include "mssql_lake.hpp"

#include <libpq-fe.h>

#include <cctype>
#include <sstream>
#include <string>
#include <vector>

namespace kafka_apply_detail {

using json = nlohmann::json;

namespace {

std::string op_char(const json& data) {
    std::string op = data.value("op", "u");
    if (op == "INSERT") {
        return "c";
    }
    if (op == "UPDATE") {
        return "u";
    }
    if (op == "DELETE") {
        return "d";
    }
    return op;
}

json row_for_apply_json(const json& data) {
    const std::string op = op_char(data);
    if (op == "d") {
        return data.contains("before") && data["before"].is_object() ? data["before"] : json::object();
    }
    return data.contains("after") && data["after"].is_object() ? data["after"] : json::object();
}

std::string build_event_id(
    const json& data,
    const json& row,
    const std::vector<std::string>& pk_cols,
    const std::string& db_engine = "mariadb") {
    std::ostringstream pk_part;
    bool any = false;
    for (const auto& col : pk_cols) {
        if (!row.contains(col)) {
            continue;
        }
        if (any) {
            pk_part << "|";
        }
        any = true;
        pk_part << col << "=" << row[col].dump();
    }
    const json source = data.contains("source") && data["source"].is_object() ? data["source"] : json::object();
    const std::string actual_engine = data.value("db_engine", source.value("db_engine", db_engine));
    std::string pos_part;
    if (actual_engine == "mssql") {
        std::string lsn;
        if (source.contains("lsn") && !source["lsn"].is_null()) {
            lsn = source["lsn"].get<std::string>();
        } else if (source.contains("gtid") && !source["gtid"].is_null()) {
            lsn = source["gtid"].get<std::string>();
        } else if (data.contains("gtid") && !data["gtid"].is_null()) {
            lsn = data["gtid"].get<std::string>();
        }
        const std::string src_db = data.value("source_database", source.value("database", ""));
        pos_part = "mssql:" + src_db + ":" + lsn;
        if (source.contains("seqval") && !source["seqval"].is_null()) {
            pos_part += ":" + source["seqval"].get<std::string>();
        }
    } else if (actual_engine == "mongodb") {
        std::string token;
        if (source.contains("gtid") && !source["gtid"].is_null()) {
            token = source["gtid"].is_string() ? source["gtid"].get<std::string>() : source["gtid"].dump();
        } else if (source.contains("resume_token") && !source["resume_token"].is_null()) {
            token = source["resume_token"].dump();
        } else if (data.contains("gtid") && !data["gtid"].is_null()) {
            token = data["gtid"].is_string() ? data["gtid"].get<std::string>() : data["gtid"].dump();
        }
        const std::string src_db = data.value("source_database", source.value("database", ""));
        pos_part = "mongo:" + src_db + ":" + token;
    } else if (source.contains("gtid") && !source["gtid"].is_null()) {
        pos_part = source["gtid"].get<std::string>();
    } else if (data.contains("gtid") && !data["gtid"].is_null()) {
        pos_part = data["gtid"].get<std::string>();
    } else {
        pos_part = source.value("file", "") + ":" + std::to_string(source.value("pos", 0LL));
    }
    const std::string schema_name = data.value("source_schema", source.value("db", ""));
    const std::string table_name = data.value("source_table", source.value("table", ""));
    if (!any) {
        pk_part << data.dump();
    }
    return pos_part + "|" + schema_name + "." + table_name + "|" + op_char(data) + "|" + pk_part.str();
}

}  // namespace

void normalize_apply_row(json& row, const std::vector<std::string>& pk_cols) {
    if (row.contains("mongo_id") && !row["mongo_id"].is_null()) {
        row["mongo_id"] = mongo_object_id_text(row["mongo_id"]);
    }
    for (const auto& col : pk_cols) {
        if (!row.contains(col) || row[col].is_null() || !row[col].is_string()) {
            continue;
        }
        const std::string s = row[col].get<std::string>();
        if (s.empty()) {
            continue;
        }
        bool numeric = true;
        for (char c : s) {
            if (!std::isdigit(static_cast<unsigned char>(c)) && c != '-') {
                numeric = false;
                break;
            }
        }
        if (numeric) {
            try {
                row[col] = std::stoll(s);
            } catch (...) {
            }
        }
    }
}

void enrich_apply_row_from_payload(
    json& row,
    const json& data,
    const std::string& op,
    const std::vector<std::string>& pk_cols) {
    if (op != "u" && op != "UPDATE") {
        normalize_apply_row(row, pk_cols);
        return;
    }
    const json before =
        data.contains("before") && data["before"].is_object() ? data["before"] : json::object();
    for (auto it = before.begin(); it != before.end(); ++it) {
        if (!row.contains(it.key()) || row[it.key()].is_null()) {
            row[it.key()] = it.value();
        }
    }
    normalize_apply_row(row, pk_cols);
}

namespace {

std::string source_database_from_event_id(const std::string& event_id, const std::size_t first_bar) {
    if (first_bar == std::string::npos) {
        return "";
    }
    const std::string pos_part = event_id.substr(0, first_bar);
    const std::size_t colon = pos_part.find(':');
    if (colon == std::string::npos) {
        return "";
    }
    const std::string prefix = pos_part.substr(0, colon);
    if (prefix != "mssql" && prefix != "mongo") {
        return "";
    }
    const std::size_t next = pos_part.find(':', colon + 1);
    if (next == std::string::npos) {
        return "";
    }
    return pos_part.substr(colon + 1, next - colon - 1);
}

}  // namespace

bool fill_table_key_from_event_id(ApplyEvent& e, const std::string& db_engine) {
    if (!e.schema_name.empty() && !e.table_name.empty()) {
        return true;
    }
    if (e.event_id.empty()) {
        return false;
    }
    const std::size_t first = e.event_id.find('|');
    if (first == std::string::npos) {
        return false;
    }
    const std::size_t second = e.event_id.find('|', first + 1);
    if (second == std::string::npos || second <= first + 1) {
        return false;
    }
    const std::string dotted = e.event_id.substr(first + 1, second - first - 1);
    const std::size_t dot = dotted.find('.');
    if (dot == std::string::npos || dot == 0 || dot + 1 >= dotted.size()) {
        return false;
    }
    const std::string src_schema = dotted.substr(0, dot);
    const std::string src_table = dotted.substr(dot + 1);
    const std::string pos_part = e.event_id.substr(0, first);
    const bool mssql_event = db_engine == "mssql" || pos_part.rfind("mssql:", 0) == 0;
    const bool mongo_event = db_engine == "mongodb" || pos_part.rfind("mongo:", 0) == 0;
    if (mssql_event) {
        const std::string src_db = source_database_from_event_id(e.event_id, first);
        if (e.schema_name.empty()) {
            e.schema_name = mssql_pg_schema_name(src_db, src_schema);
        }
        if (e.table_name.empty()) {
            e.table_name = mssql_pg_table_name(src_table);
        }
    } else if (mongo_event) {
        const std::string src_db = source_database_from_event_id(e.event_id, first);
        if (e.schema_name.empty()) {
            e.schema_name = mongo_pg_schema_name(src_db);
        }
        if (e.table_name.empty()) {
            e.table_name = mongo_pg_table_name(src_table);
        }
    } else {
        if (e.schema_name.empty()) {
            e.schema_name = src_schema;
        }
        if (e.table_name.empty()) {
            e.table_name = src_table;
        }
    }
    return !e.schema_name.empty() && !e.table_name.empty();
}

json parse_kafka_message_json(const std::string& payload) {
    for (std::size_t skip = 0; skip <= 32 && skip < payload.size(); ++skip) {
        json data = json::parse(payload.substr(skip), nullptr, false);
        if (!data.is_discarded() && data.is_object() && data.contains("op")) {
            return data;
        }
    }
    return json();
}

bool parse_kafka_payload(
    const json& data,
    ApplyEvent& out,
    const std::string& topic,
    int partition,
    long long offset,
    const std::vector<std::string>& pk_cols,
    const std::string& db_engine) {
    if (!data.is_object()) {
        return false;
    }
    const json source = data.contains("source") && data["source"].is_object() ? data["source"] : json::object();
    const std::string actual_engine = data.value("db_engine", source.value("db_engine", db_engine));

    out.op = op_char(data);
    out.row = row_for_apply_json(data);
    enrich_apply_row_from_payload(out.row, data, out.op, pk_cols);
    out.topic = topic;
    out.partition = partition;
    out.offset = offset;
    out.catalog_id = data.value("catalog_id", 0LL);
    if (data.contains("ts_ms") && !data["ts_ms"].is_null()) {
        if (data["ts_ms"].is_number_integer()) {
            out.ts_ms = data["ts_ms"].get<long long>();
        } else if (data["ts_ms"].is_number_unsigned()) {
            out.ts_ms = static_cast<long long>(data["ts_ms"].get<unsigned long long>());
        }
    }

    if (actual_engine == "mssql") {
        const std::string src_db = data.value("source_database", source.value("database", ""));
        const std::string src_schema = data.value("source_schema", source.value("db", ""));
        const std::string src_table = data.value("source_table", source.value("table", ""));
        if (src_schema.empty() || src_table.empty()) {
            return false;
        }
        out.schema_name = mssql_pg_schema_name(src_db, src_schema);
        out.table_name = mssql_pg_table_name(src_table);
        if (source.contains("lsn") && !source["lsn"].is_null()) {
            out.gtid = source["lsn"].get<std::string>();
        } else if (source.contains("gtid") && !source["gtid"].is_null()) {
            out.gtid = source["gtid"].get<std::string>();
        }
    } else if (actual_engine == "mongodb") {
        const std::string src_db = data.value("source_database", source.value("database", ""));
        const std::string src_coll = data.value("source_table", source.value("collection", ""));
        if (src_db.empty() || src_coll.empty()) {
            return false;
        }
        out.schema_name = mongo_pg_schema_name(src_db);
        out.table_name = mongo_pg_table_name(src_coll);
        if (source.contains("resume_token") && !source["resume_token"].is_null()) {
            out.gtid = source["resume_token"].dump();
        } else if (source.contains("gtid") && !source["gtid"].is_null()) {
            out.gtid = source["gtid"].get<std::string>();
        }
    } else {
        out.schema_name = data.value("source_schema", data.value("schema", ""));
        if (out.schema_name.empty()) {
            out.schema_name = source.value("db", "");
        }
        out.table_name = data.value("source_table", data.value("table", ""));
        if (out.table_name.empty()) {
            out.table_name = source.value("table", "");
        }
        if (out.schema_name.empty() || out.table_name.empty()) {
            return false;
        }
        if (source.contains("gtid") && !source["gtid"].is_null()) {
            out.gtid = source["gtid"].get<std::string>();
        }
    }

    out.event_id = build_event_id(data, out.row, pk_cols, actual_engine);
    fill_table_key_from_event_id(out, actual_engine);
    return !out.schema_name.empty() && !out.table_name.empty();
}

bool kafka_payload_matches_table(
    const json& data,
    const std::string& lake_schema,
    const std::string& lake_table,
    const std::string& db_engine) {
    if (!data.is_object()) {
        return false;
    }
    const json source = data.contains("source") && data["source"].is_object() ? data["source"] : json::object();
    const std::string actual_engine = data.value("db_engine", source.value("db_engine", db_engine));
    std::string schema_name;
    std::string table_name;
    if (actual_engine == "mssql") {
        const std::string src_db = data.value("source_database", source.value("database", ""));
        const std::string src_schema = data.value("source_schema", source.value("db", ""));
        const std::string src_table = data.value("source_table", source.value("table", ""));
        if (src_schema.empty() || src_table.empty()) {
            return false;
        }
        schema_name = mssql_pg_schema_name(src_db, src_schema);
        table_name = mssql_pg_table_name(src_table);
    } else if (actual_engine == "mongodb") {
        const std::string src_db = data.value("source_database", source.value("database", ""));
        const std::string src_coll = data.value("source_table", source.value("collection", ""));
        if (src_db.empty() || src_coll.empty()) {
            return false;
        }
        schema_name = mongo_pg_schema_name(src_db);
        table_name = mongo_pg_table_name(src_coll);
    } else {
        schema_name = data.value("source_schema", data.value("schema", ""));
        table_name = data.value("source_table", data.value("table", ""));
        if (schema_name.empty()) {
            schema_name = source.value("db", "");
        }
        if (table_name.empty()) {
            table_name = source.value("table", "");
        }
    }
    return schema_name == lake_schema && table_name == lake_table;
}

bool parse_kafka_payload(
    const char* payload,
    size_t len,
    ApplyEvent& out,
    const std::string& topic,
    int partition,
    long long offset,
    const std::vector<std::string>& pk_cols,
    const std::string& db_engine) {
    const json data = parse_kafka_message_json(std::string(payload, len));
    if (data.is_discarded() || !data.is_object()) {
        return false;
    }
    return parse_kafka_payload(data, out, topic, partition, offset, pk_cols, db_engine);
}

bool resolve_event_lake_key_from_catalog(
    PGconn* pg,
    const std::string& conn_id,
    ApplyEvent& event) {
    if (event.catalog_id <= 0 || !pg) {
        return false;
    }
    CatalogLookupRow cached;
    std::string row_conn;
    std::string src_db;
    std::string src_schema;
    std::string src_table;
    std::string eng;
    if (catalog_lookup_cache_get(event.catalog_id, cached)) {
        row_conn = cached.conn_id;
        src_db = cached.source_database;
        src_schema = cached.source_schema;
        src_table = cached.source_table;
        eng = cached.db_engine;
    } else {
        const std::string cid = std::to_string(event.catalog_id);
        const char* vals[] = {cid.c_str()};
        PGresult* res = PQexecParams(
            pg,
            "SELECT conn_id, source_database, source_schema, source_table, db_engine::text"
            " FROM cdc_catalog.catalog WHERE catalog_id = $1::bigint",
            1,
            nullptr,
            vals,
            nullptr,
            nullptr,
            0);
        if (!res || PQresultStatus(res) != PGRES_TUPLES_OK || PQntuples(res) < 1) {
            if (res) {
                PQclear(res);
            }
            return false;
        }
        const char* rconn = PQgetvalue(res, 0, 0);
        const char* sdb = PQgetvalue(res, 0, 1);
        const char* ssch = PQgetvalue(res, 0, 2);
        const char* stbl = PQgetvalue(res, 0, 3);
        const char* engc = PQgetvalue(res, 0, 4);
        row_conn = rconn ? rconn : "";
        src_db = sdb ? sdb : "";
        src_schema = ssch ? ssch : "";
        src_table = stbl ? stbl : "";
        eng = engc ? engc : "";
        PQclear(res);
        CatalogLookupRow stored;
        stored.conn_id = row_conn;
        stored.source_database = src_db;
        stored.source_schema = src_schema;
        stored.source_table = src_table;
        stored.db_engine = eng;
        catalog_lookup_cache_put(event.catalog_id, stored);
    }
    CatalogLookupRow resolved;
    resolved.conn_id = row_conn;
    resolved.source_table = src_table;
    if (!catalog_lookup_row_matches_conn(resolved, conn_id)) {
        return false;
    }
    if (eng == "mssql") {
        event.schema_name = mssql_pg_schema_name(src_db, src_schema);
        event.table_name = mssql_pg_table_name(src_table);
    } else if (eng == "mongodb") {
        event.schema_name = mongo_pg_schema_name(src_db);
        event.table_name = mongo_pg_table_name(src_table);
    } else {
        if (src_schema.empty()) {
            return false;
        }
        event.schema_name = src_schema;
        event.table_name = src_table;
    }
    return !event.schema_name.empty() && !event.table_name.empty();
}

void record_dropped_unrecoverable(
    PGconn* pg,
    const ApplyEvent& event,
    std::map<std::pair<std::string, std::string>, int>* by_table) {
    if (!by_table) {
        return;
    }
    std::string source_schema;
    std::string source_table;
    if (event.catalog_id > 0 && pg) {
        const std::string cid = std::to_string(event.catalog_id);
        const char* vals[] = {cid.c_str()};
        PGresult* res = PQexecParams(
            pg,
            "SELECT source_schema, source_table FROM cdc_catalog.catalog WHERE catalog_id = $1::bigint",
            1,
            nullptr,
            vals,
            nullptr,
            nullptr,
            0);
        if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0) {
            const char* ss = PQgetvalue(res, 0, 0);
            const char* st = PQgetvalue(res, 0, 1);
            source_schema = ss ? ss : "";
            source_table = st ? st : "";
        }
        if (res) {
            PQclear(res);
        }
    }
    if (source_schema.empty() || source_table.empty()) {
        if (event.event_id.empty()) {
            return;
        }
        const std::size_t first = event.event_id.find('|');
        if (first == std::string::npos) {
            return;
        }
        const std::size_t second = event.event_id.find('|', first + 1);
        if (second == std::string::npos || second <= first + 1) {
            return;
        }
        const std::string dotted = event.event_id.substr(first + 1, second - first - 1);
        const std::size_t dot = dotted.find('.');
        if (dot == std::string::npos || dot == 0 || dot + 1 >= dotted.size()) {
            return;
        }
        source_schema = dotted.substr(0, dot);
        source_table = dotted.substr(dot + 1);
    }
    if (source_schema.empty() || source_table.empty()) {
        return;
    }
    (*by_table)[{source_schema, source_table}] += 1;
}

}  // namespace kafka_apply_detail
