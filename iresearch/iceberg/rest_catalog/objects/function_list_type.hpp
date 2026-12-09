
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionDataType;

class FunctionListType {
public:
	FunctionListType();
	FunctionListType(const FunctionListType &) = delete;
	FunctionListType &operator=(const FunctionListType &) = delete;
	FunctionListType(FunctionListType &&) = default;
	FunctionListType &operator=(FunctionListType &&) = default;

public:
	// Deserialization
	static FunctionListType FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionListType Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	unique_ptr<FunctionDataType> element;
};

} // namespace rest_api_objects
} // namespace duckdb
