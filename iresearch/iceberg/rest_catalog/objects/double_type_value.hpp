
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class DoubleTypeValue {
public:
	DoubleTypeValue();
	DoubleTypeValue(const DoubleTypeValue &) = delete;
	DoubleTypeValue &operator=(const DoubleTypeValue &) = delete;
	DoubleTypeValue(DoubleTypeValue &&) = default;
	DoubleTypeValue &operator=(DoubleTypeValue &&) = default;

public:
	// Deserialization
	static DoubleTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	DoubleTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	double value;
};

} // namespace rest_api_objects
} // namespace duckdb
