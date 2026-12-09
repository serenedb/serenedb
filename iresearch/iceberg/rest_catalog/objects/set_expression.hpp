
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

class SetExpression {
public:
	SetExpression();
	SetExpression(const SetExpression &) = delete;
	SetExpression &operator=(const SetExpression &) = delete;
	SetExpression(SetExpression &&) = default;
	SetExpression &operator=(SetExpression &&) = default;

public:
	// Deserialization
	static SetExpression FromJSON(JSONValue obj);
	string TryFromJSON(JSONValue obj);

	// Copy
	SetExpression Copy() const;

	// Serialization
	void PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const;
	JSONMutableValue ToJSON(JSONWriter &writer) const;

public:
	ExpressionType type;
	Term term;
	vector<PrimitiveTypeValue> values;
};

} // namespace rest_api_objects
} // namespace duckdb
