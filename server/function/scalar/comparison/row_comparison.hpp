////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/planner/expression/expression.hpp"

namespace duckdb {

struct RowComparison {
  static std::unique_ptr<Expression> Create(
    ExpressionType type, std::vector<std::unique_ptr<Expression>> left,
    std::vector<std::unique_ptr<Expression>> right);
};

}  // namespace duckdb
