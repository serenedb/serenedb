#pragma once
#include "iresearch/common/common.hpp"

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/tree_delete.hpp"
namespace duckdb {
struct AnalyzeTarget {
	std::unique_ptr<TableRef> ref;
	std::vector<Identifier> columns;
};
} // namespace duckdb
