#pragma once
#include <vector>
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/result_modifier.hpp"

namespace duckdb {
struct PartitionSortedOptions {
	std::vector<std::unique_ptr<ParsedExpression>> partition_keys;
	std::vector<OrderByNode> sort_keys;
};
} // namespace duckdb
