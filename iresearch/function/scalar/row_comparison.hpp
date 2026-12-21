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
	static std::unique_ptr<Expression> Create(ExpressionType type, std::vector<std::unique_ptr<Expression>> left,
	                                     std::vector<std::unique_ptr<Expression>> right);
};

} // namespace duckdb
