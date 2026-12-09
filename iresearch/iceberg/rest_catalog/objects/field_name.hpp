
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FieldName {
public:
	FieldName();
	FieldName(const FieldName &) = delete;
	FieldName &operator=(const FieldName &) = delete;
	FieldName(FieldName &&) = default;
	FieldName &operator=(FieldName &&) = default;

public:
	// Deserialization
	static FieldName FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FieldName Copy() const;

	// Serialization
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string value;
};

} // namespace rest_api_objects
} // namespace duckdb
