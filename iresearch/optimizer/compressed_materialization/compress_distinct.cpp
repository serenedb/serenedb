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

#include "iresearch/optimizer/compressed_materialization.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void CompressedMaterialization::CompressDistinct(
  std::unique_ptr<LogicalOperator>& op) {
  auto& distinct = downCast<LogicalDistinct>(*op);
  auto& distinct_targets = distinct.distinct_targets;

  column_binding_set_t referenced_bindings;
  for (auto& target : distinct_targets) {
    if (target->GetExpressionType() !=
        ExpressionType::BOUND_COLUMN_REF) {  // LCOV_EXCL_START
      GetReferencedBindings(*target, referenced_bindings);
    }  // LCOV_EXCL_STOP
  }

  if (distinct.order_by) {
    for (auto& order : distinct.order_by->orders) {
      if (order.expression->GetExpressionType() !=
          ExpressionType::BOUND_COLUMN_REF) {  // LCOV_EXCL_START
        GetReferencedBindings(*order.expression, referenced_bindings);
      }  // LCOV_EXCL_STOP
    }
  }

  const auto filtered_target = distinct.group_limit.FilterColumn();
  if (filtered_target.IsValid()) {
    GetReferencedBindings(*distinct_targets[filtered_target.GetIndex()],
                          referenced_bindings);
  }

  // Create info for compression
  CompressedMaterializationInfo info(*op, {0}, referenced_bindings);

  // Create binding mapping
  const auto bindings = distinct.GetColumnBindings();
  const auto& types = distinct.types;
  D_ASSERT(bindings.size() == types.size());
  for (idx_t col_idx = 0; col_idx < bindings.size(); col_idx++) {
    // Distinct does not change bindings, input binding is output binding
    info.binding_map.emplace(bindings[col_idx],
                             CMBindingInfo(bindings[col_idx], types[col_idx]));
  }

  // Now try to compress
  CreateProjections(op, info);
}

}  // namespace duckdb
