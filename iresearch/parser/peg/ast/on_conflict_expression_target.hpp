#pragma once

#include <memory>
#include <vector>

#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct OnConflictExpressionTarget {
	std::vector<std::unique_ptr<ParsedExpression>> target;
	std::unique_ptr<ParsedExpression> condition;
};

} // namespace duckdb
