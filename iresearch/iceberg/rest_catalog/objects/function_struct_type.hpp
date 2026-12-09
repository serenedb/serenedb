
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/function_struct_field.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionStructType {
public:
	FunctionStructType();
	FunctionStructType(const FunctionStructType &) = delete;
	FunctionStructType &operator=(const FunctionStructType &) = delete;
	FunctionStructType(FunctionStructType &&) = default;
	FunctionStructType &operator=(FunctionStructType &&) = default;

public:
	// Deserialization
	static FunctionStructType FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionStructType Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	vector<FunctionStructField> fields;
};

} // namespace rest_api_objects
} // namespace duckdb
