#pragma once
#include "iresearch/common/common.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct AnalyzeTarget {
	unique_ptr<TableRef> ref;
	vector<Identifier> columns;
};
} // namespace duckdb
