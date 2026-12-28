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

#include <absl/algorithm/container.h>

#include "iresearch/function/scalar/compressed_materialization_utils.hpp"
#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/subquery_value.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_empty_result.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static std::unique_ptr<Expression> CreateColumnReference(
  const Expression& expr, ColumnBinding binding) {
  std::unique_ptr<Expression> result =
    std::make_unique<BoundColumnRefExpression>(expr.GetReturnType(), binding);
  if (!expr.GetAlias().empty()) {
    result->SetAlias(expr.GetAlias());
  }
  return result;
}

static std::unique_ptr<Expression> ReplaceProjectionBindings(
  LogicalProjection& proj, std::unique_ptr<Expression> root_expr) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    root_expr,
    [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>& expr) {
      D_ASSERT(colref.Depth() == 0);
      // replace the binding with a copy to the expression at the referenced
      // index
      auto& proj_expr = proj.GetExpression(colref.Binding());
      auto copy = proj_expr.Copy();
      if (!colref.GetAlias().empty()) {
        copy->SetAlias(colref.GetAlias());
      }
      expr = std::move(copy);
    });
  CMUtils::RemoveCompression(root_expr);
  return root_expr;
}

static void CollectReferencedProjections(
  LogicalProjection& proj, const Expression& expr,
  std::vector<bool>& referenced_projections) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      D_ASSERT(colref.Depth() == 0);
      D_ASSERT(colref.Binding().table_index == proj.table_index);
      referenced_projections[colref.Binding().column_index] = true;
    });
}

static void ReplaceFilterBindings(
  LogicalProjection& proj, std::unique_ptr<Expression>& expr,
  TableIndex lower_table_index,
  const std::vector<ProjectionIndex>& lower_projection_indexes) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>&) {
      D_ASSERT(colref.Depth() == 0);
      D_ASSERT(colref.Binding().table_index == proj.table_index);
      const auto projection_index =
        lower_projection_indexes[colref.Binding().column_index];
      D_ASSERT(projection_index.IsValid());
      colref.BindingMutable() =
        ColumnBinding(lower_table_index, projection_index);
    });
}

static void AddPassThroughColumns(
  std::unique_ptr<Expression>& expr, TableIndex lower_table_index,
  std::vector<std::unique_ptr<Expression>>& lower_expressions,
  column_binding_map_t<ProjectionIndex>& pass_through_indexes) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    expr, [&](BoundColumnRefExpression& colref,
              std::unique_ptr<Expression>& colref_expr) {
      if (colref.Depth() != 0) {
        return;
      }
      auto entry = pass_through_indexes.find(colref.Binding());
      if (entry == pass_through_indexes.end()) {
        const auto projection_index = ProjectionIndex(lower_expressions.size());
        entry = pass_through_indexes.emplace(colref.Binding(), projection_index)
                  .first;
        lower_expressions.push_back(colref_expr->Copy());
      }
      colref.BindingMutable() = ColumnBinding(lower_table_index, entry->second);
    });
}

std::unique_ptr<LogicalOperator> FilterPushdown::SplitProjection(
  std::unique_ptr<LogicalOperator> op,
  std::vector<std::unique_ptr<Expression>> split_expressions) {
  auto& proj = downCast<LogicalProjection>(*op);
  std::vector<bool> referenced_projections(proj.expressions.size(), false);
  for (auto& expr : split_expressions) {
    CollectReferencedProjections(proj, *expr, referenced_projections);
  }
  bool all_projections_referenced = true;
  for (auto referenced : referenced_projections) {
    if (!referenced) {
      all_projections_referenced = false;
      break;
    }
  }
  if (all_projections_referenced) {
    return AddLogicalFilter(std::move(op), std::move(split_expressions));
  }

  const auto lower_table_index = optimizer.binder.GenerateTableIndex();
  std::vector<ProjectionIndex> lower_projection_indexes(
    proj.expressions.size());
  std::vector<std::unique_ptr<Expression>> lower_expressions;
  for (idx_t projection_index = 0; projection_index < proj.expressions.size();
       projection_index++) {
    if (!referenced_projections[projection_index]) {
      continue;
    }
    lower_projection_indexes[projection_index] =
      ProjectionIndex(lower_expressions.size());
    lower_expressions.push_back(std::move(proj.expressions[projection_index]));
    proj.expressions[projection_index] = CreateColumnReference(
      *lower_expressions.back(),
      ColumnBinding(lower_table_index,
                    lower_projection_indexes[projection_index]));
  }

  column_binding_map_t<ProjectionIndex> pass_through_indexes;
  for (idx_t projection_index = 0; projection_index < proj.expressions.size();
       projection_index++) {
    if (!referenced_projections[projection_index]) {
      AddPassThroughColumns(proj.expressions[projection_index],
                            lower_table_index, lower_expressions,
                            pass_through_indexes);
    }
  }
  for (auto& expr : split_expressions) {
    ReplaceFilterBindings(proj, expr, lower_table_index,
                          lower_projection_indexes);
  }

  auto lower_projection = std::make_unique<LogicalProjection>(
    lower_table_index, std::move(lower_expressions));
  if (op->children[0]->has_estimated_cardinality) {
    lower_projection->SetEstimatedCardinality(
      op->children[0]->estimated_cardinality);
  }
  lower_projection->children.push_back(std::move(op->children[0]));
  op->children[0] =
    AddLogicalFilter(std::move(lower_projection), std::move(split_expressions));
  return op;
}

static bool CrossesDistinct(const LogicalProjection& proj,
                            const Expression& filter) {
  if (proj.children[0]->type !=
      LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return false;
  }
  auto& aggregate = downCast<LogicalAggregate>(*proj.children[0]);
  if (!aggregate.removes_duplicates) {
    return false;
  }
  const bool values_cross = !filter.IsVolatile() && aggregate.KeepsAnyRow();
  bool crosses = true;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    filter, [&](const BoundColumnRefExpression& column) {
      auto& source = *proj.expressions[column.Binding().column_index];
      crosses =
        crosses &&
        source.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
        (values_cross ||
         downCast<BoundColumnRefExpression>(source).Binding().table_index ==
           aggregate.group_index);
    });
  return crosses;
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownProjection(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_PROJECTION);
  auto& proj = downCast<LogicalProjection>(*op);
  // push filter through logical projection
  // all the BoundColumnRefExpressions in the filter should refer to the
  // LogicalProjection we can rewrite them by replacing those references with
  // the expression of the LogicalProjection node
  FilterPushdown child_pushdown(optimizer, options);
  // There are some expressions can not be pushed down. We should keep them
  // and add an extra filter operator.
  std::vector<std::unique_ptr<Expression>> remain_expressions;
  std::vector<std::unique_ptr<Expression>> split_expressions;
  const bool crosses_distinct = absl::c_all_of(
    filters,
    [&](const auto& filter) { return CrossesDistinct(proj, *filter->filter); });
  auto stays_on_top = [&](const Filter& f) {
    return ReferencesVolatileExpression(proj, *f.filter) ||
           (!f.has_barrier && !crosses_distinct &&
            BoundCastExpression::CanThrowBesidesAnnotations(*f.filter));
  };
  // a subquery computes its value outside of a TRY around the column
  auto catches_value_error = [&](const Filter& f) {
    return ExpressionIterator::CapturesErrors(*f.filter) &&
           ReferencesExpression(proj, *f.filter, SubqueryValue::CanThrow);
  };
  auto splits_off = [&](const Filter& f) {
    const bool splits_throwing =
      !f.has_barrier || ExpressionIterator::CapturesErrors(*f.filter);
    return ReferencesExpression(
      proj, *f.filter, [&](const Expression& proj_expr) {
        return (splits_throwing && proj_expr.CanThrow()) ||
               (options.projection_mode ==
                  ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS &&
                proj_expr.GetExpressionClass() !=
                  ExpressionClass::BOUND_COLUMN_REF);
      });
  };
  // barred expressions may only cross the projection if every other filter
  // does: a filter kept on top of the projection, or split off below it, would
  // otherwise be evaluated after them
  bool hold_back_barriers = false;
  for (auto& filter : filters) {
    if (!filter->has_barrier && (stays_on_top(*filter) || splits_off(*filter) ||
                                 catches_value_error(*filter))) {
      hold_back_barriers = true;
    }
  }
  for (auto& filter : filters) {
    auto& f = *filter;
    D_ASSERT(f.bindings.size() <= 1);
    if (stays_on_top(f) || (f.has_barrier && hold_back_barriers)) {
      // Volatile inputs and throwing filters cannot move across the projection.
      // Expressions carrying a barrier are the exception: a projection does not
      // remove any rows, so pushing them through it does not change which rows
      // they are evaluated on - unless another filter stays behind, see above.
      remain_expressions.push_back(std::move(f.filter));
      continue;
    }
    const bool splits = splits_off(f);
    auto result = FilterResult::UNSUPPORTED;
    if (!catches_value_error(f) &&
        (!splits || options.projection_mode ==
                      ProjectionMode::REWRITE_COMPUTED_EXPRESSIONS)) {
      bool composes_expression =
        options.projection_mode != ProjectionMode::ALLOW_COMPUTED_EXPRESSIONS &&
        ReferencesComputedExpression(proj, *f.filter);
      // rewrite the bindings within this subquery
      auto composed = ReplaceProjectionBindings(
        proj, splits ? f.filter->Copy() : std::move(f.filter));
      // add the filter to the child pushdown
      result =
        composes_expression
          ? child_pushdown.RewriteAndAddFilter(std::move(composed), splits)
          : child_pushdown.AddFilter(std::move(composed));
    }
    if (result == FilterResult::UNSUPPORTED) {
      // Compute filter-dependent projection expressions once, below the filter.
      split_expressions.push_back(std::move(f.filter));
    } else if (result == FilterResult::UNSATISFIABLE) {
      // filter statically evaluates to false, strip tree
      return std::make_unique<LogicalEmptyResult>(std::move(op));
    }
  }
  child_pushdown.GenerateFilters();
  // now push into children
  const auto filter_below =
    op->children[0]->type == LogicalOperatorType::LOGICAL_FILTER;
  op->children[0] = child_pushdown.Rewrite(std::move(op->children[0]));
  if (op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
    // child returns an empty result: generate an empty result here too
    return std::make_unique<LogicalEmptyResult>(std::move(op));
  }
  if (filter_below && split_expressions.empty()) {
    LogicalProjection::TryInlineChild(proj);
  }
  if (!split_expressions.empty()) {
    op = SplitProjection(std::move(op), std::move(split_expressions));
  }
  return AddLogicalFilter(std::move(op), std::move(remain_expressions));
}

}  // namespace duckdb
