//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/row_marker.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <memory>
#include <vector>

#include "iresearch/common/types.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

struct RowMarker {
	static std::unique_ptr<Expression> Create() {
		return std::make_unique<BoundConstantExpression>(Value::INTEGER(42));
	}

	static std::vector<LogicalType> PlanTypes(const std::vector<LogicalType> &types) {
		return types.empty() ? std::vector<LogicalType> {LogicalType::INTEGER} : types;
	}
};

} // namespace duckdb
