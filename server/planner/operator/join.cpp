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

#include "server/planner/operator/join.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"

namespace duckdb {

LogicalJoin::LogicalJoin(JoinType join_type, LogicalOperatorType logical_type)
  : LogicalOperator(logical_type), join_type(join_type) {}

std::vector<ColumnBinding> LogicalJoin::GetColumnBindings() {
  return GetDerivedColumnBindings();
}

optional_ptr<LogicalOperator> LogicalJoin::GetBindingChild() {
  return children[OutputsSide(join_type, 0) ? 0 : 1].get();
}

void LogicalJoin::DeriveColumnBindings(std::vector<ColumnBinding>& bindings) {
  const auto outputs_left = OutputsSide(join_type, 0);
  const auto& projection_map =
    outputs_left ? left_projection_map : right_projection_map;
  if (!projection_map.empty()) {
    bindings = MapBindings(bindings, projection_map);
  }
  if (join_type == JoinType::MARK) {
    // for MARK join we project the left hand side plus the MARK column
    bindings.emplace_back(mark_index, ProjectionIndex(0));
  } else if (outputs_left && OutputsSide(join_type, 1)) {
    bindings.append_range(
      MapBindings(children[1]->GetColumnBindings(), right_projection_map));
  }
}

std::vector<TableIndex> LogicalJoin::GetTableIndex() const {
  std::vector<TableIndex> result;
  if (join_type == JoinType::MARK) {
    result.emplace_back(mark_index);
  }
  return result;
}

std::string LogicalJoin::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings && join_type == JoinType::MARK) {
    return absl::StrCat(LogicalOperator::GetName(), " #", mark_index.index);
  }
#endif
  return LogicalOperator::GetName();
}

void LogicalJoin::ResolveTypes() {
  types.clear();
  if (OutputsSide(join_type, 0)) {
    types = MapTypes(children[0]->types, left_projection_map);
  }
  if (join_type == JoinType::MARK) {
    // for MARK join we project the left hand side, plus a BOOLEAN column
    // indicating the MARK
    types.emplace_back(LogicalType::BOOLEAN);
  } else if (OutputsSide(join_type, 1)) {
    types.append_range(MapTypes(children[1]->types, right_projection_map));
  }
}

void LogicalJoin::GetTableReferences(
  LogicalOperator& op, irs::containers::FlatHashSet<TableIndex>& bindings) {
  auto column_bindings = op.GetColumnBindings();
  for (auto binding : column_bindings) {
    bindings.insert(binding.table_index);
  }
}

void LogicalJoin::GetExpressionBindings(
  const Expression& root_expr,
  irs::containers::FlatHashSet<TableIndex>& bindings) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    root_expr, [&](const BoundColumnRefExpression& colref) {
      D_ASSERT(colref.Depth() == 0);
      bindings.insert(colref.Binding().table_index);
    });
}

void LogicalJoin::MoveJoinState(LogicalJoin& source, LogicalJoin& target) {
  D_ASSERT(source.join_type == target.join_type);
  target.mark_index = source.mark_index;
  target.left_projection_map = std::move(source.left_projection_map);
  target.right_projection_map = std::move(source.right_projection_map);
  target.CopyEstimateFrom(source);
}

}  // namespace duckdb
