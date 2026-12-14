//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar/row_comparison.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/expression.hpp"

namespace duckdb {

struct RowComparison {
	static unique_ptr<Expression> Create(ExpressionType type, vector<unique_ptr<Expression>> left,
	                                     vector<unique_ptr<Expression>> right);
};

} // namespace duckdb
