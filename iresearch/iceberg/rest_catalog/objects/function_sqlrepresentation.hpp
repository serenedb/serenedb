
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
namespace rest_api_objects {

class FunctionSQLRepresentation {
public:
	FunctionSQLRepresentation();
	FunctionSQLRepresentation(const FunctionSQLRepresentation &) = delete;
	FunctionSQLRepresentation &operator=(const FunctionSQLRepresentation &) = delete;
	FunctionSQLRepresentation(FunctionSQLRepresentation &&) = default;
	FunctionSQLRepresentation &operator=(FunctionSQLRepresentation &&) = default;

public:
	// Deserialization
	static FunctionSQLRepresentation FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FunctionSQLRepresentation Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	string type;
	string dialect;
	string sql;
};

} // namespace rest_api_objects
} // namespace duckdb
