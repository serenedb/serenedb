#pragma once
#include "iresearch/parser/tableref/pivotref.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct UnpivotNameValues {
	std::vector<Identifier> unpivot_names;
	PivotColumn column;
};
} // namespace duckdb
