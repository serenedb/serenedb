
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionDefinitionVersionRef {
public:
	FunctionDefinitionVersionRef();
	FunctionDefinitionVersionRef(const FunctionDefinitionVersionRef &) = delete;
	FunctionDefinitionVersionRef &operator=(const FunctionDefinitionVersionRef &) = delete;
	FunctionDefinitionVersionRef(FunctionDefinitionVersionRef &&) = default;
	FunctionDefinitionVersionRef &operator=(FunctionDefinitionVersionRef &&) = default;

public:
	// Deserialization
	static FunctionDefinitionVersionRef FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionDefinitionVersionRef Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string definition_id;
	int32_t version_id;
};

} // namespace rest_api_objects
} // namespace duckdb
