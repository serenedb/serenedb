
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FixedTypeValue {
public:
	FixedTypeValue();
	FixedTypeValue(const FixedTypeValue &) = delete;
	FixedTypeValue &operator=(const FixedTypeValue &) = delete;
	FixedTypeValue(FixedTypeValue &&) = default;
	FixedTypeValue &operator=(FixedTypeValue &&) = default;

public:
	// Deserialization
	static FixedTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FixedTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
