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

#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/optimizer/optimizer.hpp"

namespace duckdb {

class WindowSelfJoinOptimizer {
 public:
  static bool CanOptimize(const LogicalOperator& op);

  explicit WindowSelfJoinOptimizer(Optimizer& optimizer);

  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  bool CanOptimize(const BoundWindowExpression& w_expr,
                   const BoundWindowExpression& w_expr0) const;
  std::unique_ptr<LogicalOperator> OptimizeInternal(
    std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer& replacer);

  Optimizer& optimizer;
};

}  // namespace duckdb
