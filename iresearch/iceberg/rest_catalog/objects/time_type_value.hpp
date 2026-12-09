
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class TimeTypeValue {
public:
	TimeTypeValue();
	TimeTypeValue(const TimeTypeValue &) = delete;
	TimeTypeValue &operator=(const TimeTypeValue &) = delete;
	TimeTypeValue(TimeTypeValue &&) = default;
	TimeTypeValue &operator=(TimeTypeValue &&) = default;

public:
	// Deserialization
	static TimeTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	TimeTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
