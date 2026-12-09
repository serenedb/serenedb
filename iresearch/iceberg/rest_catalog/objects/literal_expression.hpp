
#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/expression_type.hpp"
#include "iresearch/iceberg/rest_catalog/objects/primitive_type_value.hpp"
#include "iresearch/iceberg/rest_catalog/objects/term.hpp"

namespace duckdb {
namespace rest_api_objects {

class LiteralExpression {
public:
	LiteralExpression();
	LiteralExpression(const LiteralExpression &) = delete;
	LiteralExpression &operator=(const LiteralExpression &) = delete;
	LiteralExpression(LiteralExpression &&) = default;
	LiteralExpression &operator=(LiteralExpression &&) = default;

public:
	// Deserialization
	static LiteralExpression FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	LiteralExpression Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	ExpressionType type;
	Term term;
	PrimitiveTypeValue value;
};

} // namespace rest_api_objects
} // namespace duckdb
