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

#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/logical_order.hpp"

namespace duckdb {

class Optimizer;

class PartitionedExecution {
 public:
  PartitionedExecution(Optimizer& optimizer,
                       std::unique_ptr<LogicalOperator>& root);

 public:
  void Optimize(std::unique_ptr<LogicalOperator>& op);
  static bool SplitsWithin(ClientContext& context, LogicalOrder& order,
                           idx_t rows);
  static bool CanSplit(ClientContext& context, LogicalOperator& op);

 private:
  Optimizer& optimizer;
  std::unique_ptr<LogicalOperator>& root;
  const idx_t num_threads;
};

}  // namespace duckdb
