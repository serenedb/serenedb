
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionDataType;

class FunctionStructField {
public:
	FunctionStructField();
	FunctionStructField(const FunctionStructField &) = delete;
	FunctionStructField &operator=(const FunctionStructField &) = delete;
	FunctionStructField(FunctionStructField &&) = default;
	FunctionStructField &operator=(FunctionStructField &&) = default;

public:
	// Deserialization
	static FunctionStructField FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionStructField Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string name;
	unique_ptr<FunctionDataType> type;
};

} // namespace rest_api_objects
} // namespace duckdb
