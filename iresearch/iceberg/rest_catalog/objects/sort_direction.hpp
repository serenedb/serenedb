
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class SortDirection {
public:
	SortDirection();
	SortDirection(const SortDirection &) = delete;
	SortDirection &operator=(const SortDirection &) = delete;
	SortDirection(SortDirection &&) = default;
	SortDirection &operator=(SortDirection &&) = default;

public:
	// Deserialization
	static SortDirection FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	SortDirection Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
