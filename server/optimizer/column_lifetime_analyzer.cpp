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

#include "server/optimizer/column_lifetime_analyzer.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/column_binding_replacer.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/optimizer/topn.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

void ColumnLifetimeAnalyzer::ExtractUnusedColumnBindings(
  const std::vector<ColumnBinding>& bindings,
  column_binding_set_t& unused_bindings) {
  for (const auto& binding : bindings) {
    if (column_references.find(binding) == column_references.end()) {
      unused_bindings.insert(binding);
    }
  }
}

void ColumnLifetimeAnalyzer::GenerateProjectionMap(
  std::vector<ColumnBinding> bindings, column_binding_set_t& unused_bindings,
  std::vector<ProjectionIndex>& projection_map) {
  projection_map.clear();
  if (unused_bindings.empty()) {
    return;
  }
  // now iterate over the result bindings of the child
  for (idx_t i = 0; i < bindings.size(); i++) {
    // if this binding does not belong to the unused bindings, add it to the
    // projection map
    if (unused_bindings.find(bindings[i]) == unused_bindings.end()) {
      projection_map.emplace_back(i);
    }
  }
  if (projection_map.size() == bindings.size()) {
    projection_map.clear();
  }
}

static void KeepOnlyNarrowestColumn(LogicalOperator& join, idx_t side,
                                    const column_binding_set_t& unused_bindings,
                                    std::vector<ProjectionIndex>& projection) {
  auto& child = *join.children[side];
  const auto columns = child.GetColumnBindings();
  if (columns.size() < 2 ||
      !absl::c_all_of(columns,
                      [&](const ColumnBinding& column) {
                        return unused_bindings.contains(column);
                      }) ||
      !absl::c_linear_search(join.GetColumnBindings(), columns[0])) {
    return;
  }
  child.ResolveOperatorTypes();
  const auto width = [](const LogicalType& type) {
    const auto physical_type = type.InternalType();
    return TypeIsConstantSize(physical_type) ? GetTypeIdSize(physical_type)
                                             : DConstants::INVALID_INDEX;
  };
  const auto narrowest = absl::c_min_element(
    child.types,
    [&](const auto& a, const auto& b) { return width(a) < width(b); });
  projection.emplace_back(narrowest - child.types.begin());
}

void ColumnLifetimeAnalyzer::StandardVisitOperator(LogicalOperator& op) {
  VisitOperatorExpressions(op);
  VisitOperatorChildren(op);
}

void ColumnLifetimeAnalyzer::ExtractColumnBindings(
  const Expression& expr, std::vector<ColumnBinding>& bindings) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& bound_ref) {
      bindings.push_back(bound_ref.Binding());
    });
}

void ColumnLifetimeAnalyzer::VisitOperator(LogicalOperator& op) {
  Verify(op);
  if (TopN::CanOptimize(op) &&
      op.children[0]->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
    // The Limit+Order fuses into a TopN, which now carries a projection map
    // (topn_optimizer moves order_by.projection_map onto it). Prune the
    // Order's unused output columns via that map, exactly like the standalone
    // ORDER_BY/TOP_N case below -- without it, columns not needed above (e.g.
    // a sort key absent from the SELECT list) survive the TopN and force an
    // extra projection above it.
    if (everything_referenced) {
      VisitOperatorExpressions(op);               // Visit LIMIT
      VisitOperatorExpressions(*op.children[0]);  // Visit ORDER
      StandardVisitOperator(
        *op.children[0]->children[0]);  // Recurse into child of ORDER
      return;
    }
    auto& order = downCast<LogicalOrder>(*op.children[0]);
    column_binding_set_t unused_bindings;
    ExtractUnusedColumnBindings(order.children[0]->GetColumnBindings(),
                                unused_bindings);
    VisitOperatorExpressions(op);               // Visit LIMIT
    VisitOperatorExpressions(order);            // Visit ORDER
    StandardVisitOperator(*order.children[0]);  // Recurse into child of ORDER
    GenerateProjectionMap(order.children[0]->GetColumnBindings(),
                          unused_bindings, order.projection_map);
    return;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      auto& aggregate = downCast<LogicalAggregate>(op);
      aggregate.unread_groups.clear();
      if (!everything_referenced) {
        for (const auto group :
             ProjectionIndex::GetIndexes(aggregate.groups.size())) {
          aggregate.unread_groups.push_back(!column_references.contains(
            ColumnBinding(aggregate.group_index, group)));
        }
      }
      // recurse into the children of the aggregate
      ColumnLifetimeAnalyzer analyzer(optimizer, root);
      analyzer.StandardVisitOperator(op);
      return;
    }
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& comp_join = downCast<LogicalComparisonJoin>(op);
      if (everything_referenced) {
        break;
      }

      // FIXME: for now, we only push into the projection map for equality
      // (hash) joins
      idx_t has_range = 0;
      bool prefer_range_joins =
        Settings::Get<PreferRangeJoinsSetting>(optimizer.context);
      if (!comp_join.HasEquality(has_range) || prefer_range_joins) {
        return;
      }

      column_binding_set_t lhs_unused;
      column_binding_set_t rhs_unused;
      ExtractUnusedColumnBindings(op.children[0]->GetColumnBindings(),
                                  lhs_unused);
      ExtractUnusedColumnBindings(op.children[1]->GetColumnBindings(),
                                  rhs_unused);

      StandardVisitOperator(op);

      // then generate the projection map
      if (op.type != LogicalOperatorType::LOGICAL_ASOF_JOIN) {
        // FIXME: left_projection_map in ASOF join
        GenerateProjectionMap(op.children[0]->GetColumnBindings(), lhs_unused,
                              comp_join.left_projection_map);
        KeepOnlyNarrowestColumn(op, 0, lhs_unused,
                                comp_join.left_projection_map);
      }
      GenerateProjectionMap(op.children[1]->GetColumnBindings(), rhs_unused,
                            comp_join.right_projection_map);
      KeepOnlyNarrowestColumn(op, 1, rhs_unused,
                              comp_join.right_projection_map);
      return;
    }
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      //! When RETURNING is used, a PROJECTION is the top level operator for
      //! INSERTS, UPDATES, and DELETES We still need to project all values from
      //! these operators so the projection on top of them can select from only
      //! the table values being inserted.
    case LogicalOperatorType::LOGICAL_GET:
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_PIVOT:
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      // for set operations/materialized CTEs we don't remove anything, just
      // recursively visit the children
      // FIXME: for UNION we can remove unreferenced columns as long as
      // everything_referenced is false (i.e. we encounter a UNION node that is
      // not preceded by a DISTINCT)
      ColumnLifetimeAnalyzer analyzer(optimizer, root, true);
      analyzer.StandardVisitOperator(op);
      return;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      // then recurse into the children of this projection
      ColumnLifetimeAnalyzer analyzer(optimizer, root);
      analyzer.StandardVisitOperator(op);
      return;
    }
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_TOP_N: {
      if (everything_referenced) {
        break;
      }
      auto& projection_map = op.type == LogicalOperatorType::LOGICAL_TOP_N
                               ? downCast<LogicalTopN>(op).projection_map
                               : downCast<LogicalOrder>(op).projection_map;

      column_binding_set_t unused_bindings;
      ExtractUnusedColumnBindings(op.children[0]->GetColumnBindings(),
                                  unused_bindings);

      StandardVisitOperator(op);

      GenerateProjectionMap(op.children[0]->GetColumnBindings(),
                            unused_bindings, projection_map);
      return;
    }
    case LogicalOperatorType::LOGICAL_FILTER: {
      auto& filter = downCast<LogicalFilter>(op);
      if (everything_referenced) {
        break;
      }

      // filter, figure out which columns are not needed after the filter
      column_binding_set_t unused_bindings;
      ExtractUnusedColumnBindings(op.children[0]->GetColumnBindings(),
                                  unused_bindings);

      StandardVisitOperator(op);

      // then generate the projection map
      GenerateProjectionMap(op.children[0]->GetColumnBindings(),
                            unused_bindings, filter.projection_map);

      return;
    }
    default:
      break;
  }
  StandardVisitOperator(op);
}

void ColumnLifetimeAnalyzer::Verify(LogicalOperator& op) {
#ifdef DEBUG
  DUCKDB_DEBUG_VERIFY_GUARD();
  if (!SDB_FAILURE_ARMED("verification_projection")) {
    return;
  }
  if (everything_referenced) {
    return;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      AddVerificationProjection(op.children[0], join.left_projection_map);
      if (join.join_type != JoinType::MARK) {  // Can't mess up the mark_index
        AddVerificationProjection(op.children[1], join.right_projection_map);
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      AddVerificationProjection(op.children[0],
                                downCast<LogicalOrder>(op).projection_map);
      break;
    case LogicalOperatorType::LOGICAL_FILTER:
      AddVerificationProjection(op.children[0],
                                downCast<LogicalFilter>(op).projection_map);
      break;
    default:
      break;
  }
#endif
}

void ColumnLifetimeAnalyzer::AddVerificationProjection(
  std::unique_ptr<LogicalOperator>& child,
  std::vector<ProjectionIndex>& projection_map) {
  child->ResolveOperatorTypes();
  const auto child_types = child->types;
  const auto child_bindings = child->GetColumnBindings();
  const auto column_count = child_bindings.size();

  // If our child has columns [i, j], we will generate a projection like so
  // [NULL, j, NULL, i, NULL]
  const auto projection_column_count = column_count * 2 + 1;

  // The parent's projection map indexes positions in the child, remap it to the
  // shuffled layout
  for (auto& entry : projection_map) {
    entry = ProjectionIndex(projection_column_count - 2 - entry.GetIndex() * 2);
  }
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(projection_column_count);

  // First fill with all NULLs
  for (idx_t col_idx = 0; col_idx < projection_column_count; col_idx++) {
    expressions.emplace_back(
      std::make_unique<BoundConstantExpression>(Value(LogicalType::UTINYINT)));
  }

  // Now place the "real" columns in their respective positions, while keeping
  // track of which column becomes which
  const auto table_index = optimizer.binder.GenerateTableIndex();
  ColumnBindingReplacer replacer;
  for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
    const auto& old_binding = child_bindings[col_idx];
    ProjectionIndex new_col_idx(projection_column_count - 2 - col_idx * 2);
    expressions[new_col_idx] = std::make_unique<BoundColumnRefExpression>(
      child_types[col_idx], old_binding);
    replacer.replacement_bindings.emplace_back(
      old_binding, ColumnBinding(table_index, new_col_idx));
  }

  // Create a projection and swap the operators accordingly
  auto projection =
    std::make_unique<LogicalProjection>(table_index, std::move(expressions));
  projection->CopyEstimateFrom(*child);
  projection->children.emplace_back(std::move(child));
  child = std::move(projection);

  // Replace references to the old binding (higher up in the plan) with
  // references to the new binding
  replacer.stop_operator = child.get();
  replacer.VisitOperator(root);

  // Add new bindings to column_references, else they are considered "unused"
  for (const auto& replacement_binding : replacer.replacement_bindings) {
    if (column_references.find(replacement_binding.old_binding) !=
        column_references.end()) {
      column_references.insert(replacement_binding.new_binding);
    }
  }
}

std::unique_ptr<Expression> ColumnLifetimeAnalyzer::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  column_references.insert(expr.Binding());
  return nullptr;
}

std::unique_ptr<Expression> ColumnLifetimeAnalyzer::VisitReplace(
  BoundReferenceExpression& expr, std::unique_ptr<Expression>* expr_ptr) {
  // BoundReferenceExpression should not be used here yet, they only belong in
  // the physical plan
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("BoundReferenceExpression should not be used here yet!"));
}

}  // namespace duckdb
