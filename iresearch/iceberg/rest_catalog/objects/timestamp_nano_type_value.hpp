
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class TimestampNanoTypeValue {
public:
	TimestampNanoTypeValue();
	TimestampNanoTypeValue(const TimestampNanoTypeValue &) = delete;
	TimestampNanoTypeValue &operator=(const TimestampNanoTypeValue &) = delete;
	TimestampNanoTypeValue(TimestampNanoTypeValue &&) = default;
	TimestampNanoTypeValue &operator=(TimestampNanoTypeValue &&) = default;

public:
	// Deserialization
	static TimestampNanoTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	TimestampNanoTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
