
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class UUIDTypeValue {
public:
	UUIDTypeValue();
	UUIDTypeValue(const UUIDTypeValue &) = delete;
	UUIDTypeValue &operator=(const UUIDTypeValue &) = delete;
	UUIDTypeValue(UUIDTypeValue &&) = default;
	UUIDTypeValue &operator=(UUIDTypeValue &&) = default;

public:
	// Deserialization
	static UUIDTypeValue FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	UUIDTypeValue Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
