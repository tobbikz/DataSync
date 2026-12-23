#include "pg_array_literal.hpp"

namespace {

bool text_elem_needs_quotes(const std::string& value) {
    if (value.empty()) {
        return true;
    }
    for (unsigned char c : value) {
        if (c == '"' || c == '\\' || c == ',' || c == '{' || c == '}' || c <= ' ') {
            return true;
        }
    }
    return false;
}

std::string quote_text_elem(const std::string& value) {
    std::string out = "\"";
    for (char c : value) {
        if (c == '\\' || c == '"') {
            out.push_back('\\');
        }
        out.push_back(c);
    }
    out.push_back('"');
    return out;
}

}  // namespace

std::string pg_bigint_array_literal(const std::vector<long long>& values) {
    std::string out = "{";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i > 0) {
            out += ",";
        }
        out += std::to_string(values[i]);
    }
    out += "}";
    return out;
}

std::string pg_text_array_literal(const std::vector<std::string>& values) {
    std::string out = "{";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i > 0) {
            out += ",";
        }
        if (text_elem_needs_quotes(values[i])) {
            out += quote_text_elem(values[i]);
        } else {
            out += values[i];
        }
    }
    out += "}";
    return out;
}
