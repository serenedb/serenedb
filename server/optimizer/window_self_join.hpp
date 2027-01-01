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

#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/optimizer.hpp"

namespace duckdb {

class WindowSelfJoinOptimizer {
 public:
  static bool CanOptimize(const LogicalOperator& op);

  explicit WindowSelfJoinOptimizer(Optimizer& optimizer)
    : optimizer(optimizer) {}

  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);
  bool WasChanged() const { return changed; }

 private:
  bool CanOptimize(const BoundWindowExpression& w_expr,
                   const BoundWindowExpression& w_expr0) const;
  std::unique_ptr<LogicalOperator> OptimizeInternal(
    std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer& replacer);

  Optimizer& optimizer;
  bool changed = false;
};

}  // namespace duckdb
