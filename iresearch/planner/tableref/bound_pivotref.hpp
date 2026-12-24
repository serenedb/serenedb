//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/tableref/bound_pivotref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/utils/copy_of.hpp"

namespace duckdb {

struct BoundPivotInfo {
	//! The number of group columns
	idx_t group_count;
	//! The set of types
	std::vector<LogicalType> types;
	//! The set of values to pivot on
	std::vector<std::string> pivot_values;
	//! The set of aggregate functions that is being executed
	std::vector<std::unique_ptr<Expression>> aggregates;

	BoundPivotInfo Copy() const {
		return {group_count, types, pivot_values, irs::utils::CopyOf(aggregates)};
	}

	void Serialize(Serializer &serializer) const;
};

class BoundPivotRef {
public:
	TableIndex bind_index;
	//! The binder used to bind the child of the pivot
	std::shared_ptr<Binder> child_binder;
	//! The child node of the pivot
	BoundStatement child;
	//! The bound pivot info
	BoundPivotInfo bound_pivot;
};
} // namespace duckdb
