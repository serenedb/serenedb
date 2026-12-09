
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type_value.hpp"

namespace duckdb {
namespace rest_api_objects {

class Type;

class StructField {
public:
	StructField();
	StructField(const StructField &) = delete;
	StructField &operator=(const StructField &) = delete;
	StructField(StructField &&) = default;
	StructField &operator=(StructField &&) = default;

public:
	// Deserialization
	static StructField FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	StructField Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	int32_t id;
	string name;
	unique_ptr<Type> type;
	bool required;
	optional<string> _doc;
	optional<PrimitiveTypeValue> initial_default;
	optional<PrimitiveTypeValue> write_default;
};

} // namespace rest_api_objects
} // namespace duckdb
