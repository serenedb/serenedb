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

#include "iresearch/utils/constants.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

class LogicalOperator;
class Optimizer;

class LimitPushdown {
 public:
  //! Optimize PROJECTION + LIMIT to LIMIT + Projection
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  //! Whether we can perform the optimization on this operator
  static bool CanOptimize(LogicalOperator& op);
};

}  // namespace duckdb
