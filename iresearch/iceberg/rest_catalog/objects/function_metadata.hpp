
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/function_definition.hpp"
#include "iresearch/iceberg/rest_catalog/objects/function_definition_log_entry.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionMetadata {
public:
	FunctionMetadata();
	FunctionMetadata(const FunctionMetadata &) = delete;
	FunctionMetadata &operator=(const FunctionMetadata &) = delete;
	FunctionMetadata(FunctionMetadata &&) = default;
	FunctionMetadata &operator=(FunctionMetadata &&) = default;

public:
	// Deserialization
	static FunctionMetadata FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionMetadata Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string function_uuid;
	int32_t format_version;
	vector<FunctionDefinition> definitions;
	vector<FunctionDefinitionLogEntry> definition_log;
	optional<string> location;
	optional<case_insensitive_map_t<string>> properties;
	optional<bool> secure;
	optional<string> _doc;
};

} // namespace rest_api_objects
} // namespace duckdb
