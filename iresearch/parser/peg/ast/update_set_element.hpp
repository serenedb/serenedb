#pragma once
#include "iresearch/common/query_location.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {
struct UpdateSetElement {
	string column;
	unique_ptr<ParsedExpression> expression;
	QueryLocation location;
};
} // namespace duckdb
