
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionDataType;

class FunctionParameter {
public:
	FunctionParameter();
	FunctionParameter(const FunctionParameter &) = delete;
	FunctionParameter &operator=(const FunctionParameter &) = delete;
	FunctionParameter(FunctionParameter &&) = default;
	FunctionParameter &operator=(FunctionParameter &&) = default;

public:
	// Deserialization
	static FunctionParameter FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionParameter Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	unique_ptr<FunctionDataType> type;
	string name;
	optional<string> _doc;
};

} // namespace rest_api_objects
} // namespace duckdb
