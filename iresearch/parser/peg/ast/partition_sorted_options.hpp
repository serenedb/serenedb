#pragma once
#include "iresearch/common/vector.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {
struct PartitionSortedOptions {
	vector<unique_ptr<ParsedExpression>> partition_keys;
	vector<unique_ptr<ParsedExpression>> sort_keys;
};
} // namespace duckdb
