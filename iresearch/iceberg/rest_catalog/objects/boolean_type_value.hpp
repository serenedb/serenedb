
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class BooleanTypeValue {
public:
	BooleanTypeValue();
	BooleanTypeValue(const BooleanTypeValue &) = delete;
	BooleanTypeValue &operator=(const BooleanTypeValue &) = delete;
	BooleanTypeValue(BooleanTypeValue &&) = default;
	BooleanTypeValue &operator=(BooleanTypeValue &&) = default;

public:
	// Deserialization
	static BooleanTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	BooleanTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	bool value;
};

} // namespace rest_api_objects
} // namespace duckdb
