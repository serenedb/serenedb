#pragma once
#include "iresearch/parser/parsed_expression.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct JoinQualifier {
	unique_ptr<ParsedExpression> on_clause;
	vector<Identifier> using_columns;
};

} // namespace duckdb
