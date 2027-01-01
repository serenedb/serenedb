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

#include "server/planner/operator/operator.hpp"

namespace duckdb {

class Optimizer;
class LogicalOperator;

//! The CommonSubplanOptimizer optimizer detects common subplans, and converts
//! them to refs of a materialized CTE
class CommonSubplanOptimizer {
 public:
  explicit CommonSubplanOptimizer(Optimizer& optimizer_p)
    : optimizer(optimizer_p) {}

 public:
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  //! The optimizer
  Optimizer& optimizer;
};

}  // namespace duckdb
