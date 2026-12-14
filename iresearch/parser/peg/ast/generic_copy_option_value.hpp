#pragma once

#include "iresearch/common/vector.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {

struct GenericCopyOptionValue {
	bool has_value = false;
	bool is_order_list = false;
	vector<OrderByNode> order_list;
	unique_ptr<ParsedExpression> expression;
};

} // namespace duckdb
