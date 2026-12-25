#pragma once

#include <vector>
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {

struct GenericCopyOptionValue {
	bool has_value = false;
	bool is_order_list = false;
	std::vector<OrderByNode> order_list;
	std::unique_ptr<ParsedExpression> expression;
};

} // namespace duckdb
