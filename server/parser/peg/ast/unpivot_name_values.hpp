#pragma once
#include "server/parser/tableref/pivot.hpp"

#include "iresearch/types/identifier.hpp"
namespace duckdb {
struct UnpivotNameValues {
	std::vector<Identifier> unpivot_names;
	PivotColumn column;
};
} // namespace duckdb
