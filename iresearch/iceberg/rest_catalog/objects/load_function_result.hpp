
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/function_metadata.hpp"

namespace duckdb {
namespace rest_api_objects {

class LoadFunctionResult {
public:
	LoadFunctionResult();
	LoadFunctionResult(const LoadFunctionResult &) = delete;
	LoadFunctionResult &operator=(const LoadFunctionResult &) = delete;
	LoadFunctionResult(LoadFunctionResult &&) = default;
	LoadFunctionResult &operator=(LoadFunctionResult &&) = default;

public:
	// Deserialization
	static LoadFunctionResult FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	LoadFunctionResult Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	FunctionMetadata metadata;
	optional<string> metadata_location;
};

} // namespace rest_api_objects
} // namespace duckdb
