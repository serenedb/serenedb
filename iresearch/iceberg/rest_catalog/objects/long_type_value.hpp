
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class LongTypeValue {
public:
	LongTypeValue();
	LongTypeValue(const LongTypeValue &) = delete;
	LongTypeValue &operator=(const LongTypeValue &) = delete;
	LongTypeValue(LongTypeValue &&) = default;
	LongTypeValue &operator=(LongTypeValue &&) = default;

public:
	// Deserialization
	static LongTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	LongTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	int64_t value;
};

} // namespace rest_api_objects
} // namespace duckdb
