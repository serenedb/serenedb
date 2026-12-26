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

#include "iresearch/planner/logical_operator_visitor.hpp"

namespace duckdb {

class Optimizer;

//! Rewrites aggregate functions. Currently registered rules:
//! AVG(x) -> SUM(x) / COUNT(x)
//! SUM(x + C) -> SUM(x) + C * COUNT(x)
class AggregateFunctionRewriter {
 public:
  explicit AggregateFunctionRewriter(Optimizer& optimizer)
    : optimizer(optimizer) {}

  void Optimize(std::unique_ptr<LogicalOperator>& op);

 private:
  Optimizer& optimizer;
};

}  // namespace duckdb
