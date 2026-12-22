#pragma once

#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {

struct MethodArguments {
	std::vector<FunctionArgument> arguments;
	std::vector<OrderByNode> order_bys;
	bool distinct = false;
	bool has_ignore_nulls = false;
	bool ignore_nulls = false;
};

} // namespace duckdb
