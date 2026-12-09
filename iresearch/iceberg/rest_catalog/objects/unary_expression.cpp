
#include "iresearch/iceberg/rest_catalog/objects/unary_expression.hpp"

#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/iceberg/rest_catalog/objects/json_utils.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"

namespace duckdb {
namespace rest_api_objects {

UnaryExpression::UnaryExpression() {
}

UnaryExpression UnaryExpression::FromJSON(JSONValue obj) {
	UnaryExpression res;
	auto error = res.TryFromJSON(obj);
	if (!error.empty()) {
		throw InvalidInputException(error);
	}
	return res;
}

UnaryExpression UnaryExpression::Copy() const {
	UnaryExpression res;
	res.type = type.Copy();
	res.term = term.Copy();
	return res;
}

string UnaryExpression::TryFromJSON(JSONValue obj) {
	string error;
	auto type_val = obj.GetMember("type");
	if (!type_val.IsValid()) {
		return "UnaryExpression required property 'type' is missing";
	} else {
		error = type.TryFromJSON(type_val);
		if (!error.empty()) {
			return error;
		}
	}
	auto term_val = obj.GetMember("term");
	if (!term_val.IsValid()) {
		return "UnaryExpression required property 'term' is missing";
	} else {
		error = term.TryFromJSON(term_val);
		if (!error.empty()) {
			return error;
		}
	}
	return "";
}

void UnaryExpression::PopulateJSON(JSONWriter &writer, JSONMutableValue obj) const {
	// Serialize: type
	auto type_json = type.ToJSON(writer);
	obj.Add("type", type_json);

	// Serialize: term
	auto term_json = term.ToJSON(writer);
	obj.Add("term", term_json);
}

JSONMutableValue UnaryExpression::ToJSON(JSONWriter &writer) const {
	auto obj = writer.CreateObject();
	PopulateJSON(writer, obj);
	return obj;
}

} // namespace rest_api_objects
} // namespace duckdb
