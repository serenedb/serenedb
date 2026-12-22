#pragma once
#include "iresearch/utils/basics.hpp"

#include "iresearch/types/identifier.hpp"
#include "server/parser/tree_delete.hpp"
namespace duckdb {
struct AnalyzeTarget {
	std::unique_ptr<TableRef> ref;
	std::vector<Identifier> columns;
};
} // namespace duckdb
