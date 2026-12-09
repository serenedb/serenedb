
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class IntegerTypeValue {
public:
	IntegerTypeValue();
	IntegerTypeValue(const IntegerTypeValue &) = delete;
	IntegerTypeValue &operator=(const IntegerTypeValue &) = delete;
	IntegerTypeValue(IntegerTypeValue &&) = default;
	IntegerTypeValue &operator=(IntegerTypeValue &&) = default;

public:
	// Deserialization
	static IntegerTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	IntegerTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	int32_t value;
};

} // namespace rest_api_objects
} // namespace duckdb
