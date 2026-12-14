#pragma once
#include <vector>
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {
struct PartitionSortedOptions {
	std::vector<std::unique_ptr<ParsedExpression>> partition_keys;
	std::vector<std::unique_ptr<ParsedExpression>> sort_keys;
};
} // namespace duckdb
