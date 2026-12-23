#pragma once

#include <string>
#include <vector>

/** PostgreSQL bigint[] literal, e.g. {1,2,3} or {}. */
std::string pg_bigint_array_literal(const std::vector<long long>& values);

/**
 * PostgreSQL text[] literal. Quotes elements that contain quotes, backslashes,
 * commas, braces, whitespace, or that are empty.
 */
std::string pg_text_array_literal(const std::vector<std::string>& values);
