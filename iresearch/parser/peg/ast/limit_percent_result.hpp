#pragma once
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct LimitPercentResult {
	bool is_percent = false;
	std::unique_ptr<ParsedExpression> expression;
};
} // namespace duckdb
