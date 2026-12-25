#pragma once
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {
struct DistinctClause {
	bool is_distinct;
	std::vector<std::unique_ptr<ParsedExpression>> distinct_targets;
};
} // namespace duckdb
