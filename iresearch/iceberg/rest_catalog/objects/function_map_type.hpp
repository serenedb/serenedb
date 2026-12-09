
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionDataType;

class FunctionMapType {
public:
	FunctionMapType();
	FunctionMapType(const FunctionMapType &) = delete;
	FunctionMapType &operator=(const FunctionMapType &) = delete;
	FunctionMapType(FunctionMapType &&) = default;
	FunctionMapType &operator=(FunctionMapType &&) = default;

public:
	// Deserialization
	static FunctionMapType FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionMapType Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	unique_ptr<FunctionDataType> key;
	unique_ptr<FunctionDataType> value;
};

} // namespace rest_api_objects
} // namespace duckdb
