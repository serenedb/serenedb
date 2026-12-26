////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/planner/expression.hpp"

namespace duckdb {

struct RowComparison {
	static std::unique_ptr<Expression> Create(ExpressionType type, std::vector<std::unique_ptr<Expression>> left,
	                                     std::vector<std::unique_ptr<Expression>> right);
};

} // namespace duckdb
