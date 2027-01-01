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

#include <memory>

#include "iresearch/runtime/client_context.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class RowNumberRewriter {
 public:
  explicit RowNumberRewriter(ClientContext& context) : context(context) {}

  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  std::unique_ptr<LogicalOperator> RewritePlan(
    std::unique_ptr<LogicalOperator> op, bool shows_output_order,
    ColumnBindingReplacer& replacer);
  bool CanOptimize(LogicalOperator& op);
  std::unique_ptr<LogicalOperator> RewriteGet(
    std::unique_ptr<LogicalOperator> op, ColumnBindingReplacer& replacer);

  ClientContext& context;
};

}  // namespace duckdb
