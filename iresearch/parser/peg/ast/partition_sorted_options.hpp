#pragma once
#include "iresearch/common/vector.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {
struct PartitionSortedOptions {
	vector<unique_ptr<ParsedExpression>> partition_keys;
	vector<OrderByNode> sort_keys;
};
} // namespace duckdb
