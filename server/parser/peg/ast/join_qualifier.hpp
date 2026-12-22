#pragma once
#include "server/parser/parsed_expression.hpp"

#include "iresearch/types/identifier.hpp"
namespace duckdb {
struct JoinQualifier {
	std::unique_ptr<ParsedExpression> on_clause;
	std::vector<Identifier> using_columns;
};

} // namespace duckdb
