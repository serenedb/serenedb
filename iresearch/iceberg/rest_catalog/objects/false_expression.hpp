
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/expression_type.hpp"

namespace duckdb {
namespace rest_api_objects {

class FalseExpression {
public:
	FalseExpression();
	FalseExpression(const FalseExpression &) = delete;
	FalseExpression &operator=(const FalseExpression &) = delete;
	FalseExpression(FalseExpression &&) = default;
	FalseExpression &operator=(FalseExpression &&) = default;

public:
	// Deserialization
	static FalseExpression FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	FalseExpression Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	ExpressionType type;
};

} // namespace rest_api_objects
} // namespace duckdb
