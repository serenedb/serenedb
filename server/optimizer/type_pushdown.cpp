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

#include "server/optimizer/type_pushdown.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <memory>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/projection_index.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/visitor.hpp"

/*
 * This pass implements type pushdown for file readers. If a LOGICAL_PROJECTION
 * has a LOGICAL_GET as a child, and for some column that's cast in
 * LOGICAL_PROJECTION there is no other usage (including uncasted) in the query,
 * and file reader supports projection expression pushdown, we can push down the
 * type cast into LOGICAL_GET.
 *
 * Example: SELECT ts::TIMESTAMP FROM file_reader();
 * We can push TIMESTAMP as ts's output type to file_reader();
 */

namespace duckdb {
namespace {

bool TakesPushdown(const LogicalGet& get, bool casts) {
  if (casts) {
    return get.function.TakesPushedCasts();
  }
  return get.function.projection_expression_pushdown;
}

bool AppliesColumnFunction(const Expression& expr) {
  if (ExpressionFilter::GetColumnFunction(expr) ||
      ExpressionFilter::GetLengthComparison(expr)) {
    return true;
  }
  bool applies = false;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    applies = applies || AppliesColumnFunction(child);
  });
  return applies;
}

void EmptinessAsLength(ClientContext& context,
                       std::unique_ptr<Expression>& expr) {
  const auto emptiness = ExpressionFilter::GetLengthComparison(*expr);
  if (!emptiness || !emptiness->IsEmptiness() ||
      emptiness->function.input->GetExpressionClass() !=
        ExpressionClass::BOUND_REF) {
    return;
  }
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(emptiness->function.input->Copy());
  expr = BoundComparisonExpression::Create(
    emptiness->comparison,
    BindBuiltinScalarFunction(context, OctetLengthFun::Name,
                              std::move(arguments)),
    std::make_unique<BoundConstantExpression>(
      Value::BIGINT(emptiness->constant)));
}

void KeepFilterTargets(const LogicalComparisonJoin& join, Analyses& analyses) {
  if (!join.filter_pushdown) {
    return;
  }
  for (const auto& target : join.filter_pushdown->probe_info) {
    for (const auto& column : target.columns) {
      const auto [table_index, column_index] = column.probe_column_index;
      if (const auto it = analyses.find(table_index); it != analyses.end()) {
        it->second.col_to_expr[column_index] = nullptr;
      }
    }
  }
}

}  // namespace

// A passthrough projection only forwards its child columns, e.g. a VIEW's
// "SELECT col".
static bool IsPassthrough(const LogicalProjection& projection) {
  if (projection.expressions.empty()) {
    return false;  // don't register empty projections in Projections
  }
  for (const auto& e : projection.expressions) {
    if (e->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      return false;
    }
  }
  return true;
}

void FindGetsAndProjections(LogicalOperator& op, Analyses& analyses,
                            Projections& projections, bool casts,
                            optional_ptr<const LogicalOperator> parent) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_BUILD_INDEX:
      if (!casts) {
        return;
      }
      break;
    case LogicalOperatorType::LOGICAL_EXPLAIN:
      if (downCast<LogicalExplain>(op).explain_type ==
          ExplainType::EXPLAIN_SQL) {
        return;
      }
      break;
    case LogicalOperatorType::LOGICAL_GET: {
      if (auto& get = downCast<LogicalGet>(op); TakesPushdown(get, casts)) {
        analyses.emplace(get.table_index, GetAnalysis{get, {}});
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      LogicalProjection& projection = downCast<LogicalProjection>(op);
      D_ASSERT(projection.children.size() == 1);
      auto& child = *projection.children[0];
      const bool computes =
        !casts && parent &&
        (parent->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
         parent->type == LogicalOperatorType::LOGICAL_PROJECTION);
      if (!computes && !IsPassthrough(projection)) {
        break;
      }

      LogicalGet* get = nullptr;

      // queries with LIMIT may include a STREAMING_LIMIT between PROJECTION and
      // GET. See test/optimizer/pushdown/scalar_function_pushdown_limit.test
      if (child.type == LogicalOperatorType::LOGICAL_LIMIT) {
        if (auto& limit = downCast<LogicalLimit>(child);
            limit.children.size() == 1 &&
            limit.children[0]->type == LogicalOperatorType::LOGICAL_GET) {
          get = &downCast<LogicalGet>(*limit.children[0]);
        }
      } else if (child.type == LogicalOperatorType::LOGICAL_GET) {
        get = &downCast<LogicalGet>(child);
      }

      if (get && TakesPushdown(*get, casts)) {
        projections.emplace(projection.table_index, &projection);
      }
      break;
    }
    default:
      break;
  }

  for (auto& child : op.children) {
    FindGetsAndProjections(*child, analyses, projections, casts, &op);
  }
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    KeepFilterTargets(downCast<LogicalComparisonJoin>(op), analyses);
  }
}

std::optional<GetBinding> Resolve(ColumnBinding binding, Analyses& analyses,
                                  const Projections& projections) {
  const auto projection_column_index = binding.column_index;
  LogicalProjection* projection = nullptr;
  auto it = analyses.find(binding.table_index);
  if (it == analyses.end()) {
    const auto projection_it = projections.find(binding.table_index);
    if (projection_it == projections.end()) {
      return std::nullopt;
    }
    projection = projection_it->second;
    const auto& inner = projection->expressions[binding.column_index];
    if (inner->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
      return std::nullopt;
    }
    binding = downCast<BoundColumnRefExpression>(*inner).Binding();
    it = analyses.find(binding.table_index);
    if (it == analyses.end()) {
      return std::nullopt;
    }
  }
  if (it->second.get.GetColumnIds()[binding.column_index].IsVirtualColumn()) {
    return std::nullopt;
  }
  return {
    {it->second, binding.column_index, projection, projection_column_index}};
}

void CastCollect::VisitOperator(LogicalOperator& op) {
  /*
   * Logical projection expressions are columns which reference underlying
   * GETs. Don't process them, as they would add conflicts for every column
   * used in projection. Example: PROJECTION(col) -> GET(col). We don't want
   * to visit BoundColumnRefExpression in PROJECTION to avoid registering a
   * non-existent conflict.
   *
   * However, CastReplace will visit them because we need to update their
   * types if pushdown succeeded.
   */
  if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
    return LogicalOperatorVisitor::VisitOperator(op);
  }
  auto& projection = downCast<LogicalProjection>(op);

  // Only push casts from a projection that forwards just column refs and
  // casts and reaches a GET without a join in between. A constant or other
  // expression makes the projection ineligible.
  // See test/sql/copy/csv/test_csv_error_message_type.test (top-level cast
  // to VARCHAR must still push) and test_large_integer_detection.test (a
  // nested cast to VARCHAR must not).
  bool clean = projection.ReachesCastPushdown();
  for (const auto& e : projection.expressions) {
    if (e->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
        BoundCastExpression::IsCast(*e)) {
      continue;
    }
    clean = false;
  }
  if (clean) {
    for (const auto& e : projection.expressions) {
      if (BoundCastExpression::IsCast(*e)) {
        top_level_casts.insert(e.get());
      }
    }
  }
  if (projections.count(projection.table_index)) {
    VisitOperatorChildren(op);
    return;
  }

  LogicalOperatorVisitor::VisitOperator(op);
}

std::unique_ptr<Expression> CastCollect::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) {
  if (const auto binding = Resolve(expr.Binding(), analyses, projections)) {
    // Column is used without cast applied to it, register a conflict.
    // Not emplace() as we need to update the value if it was present
    binding->analysis.col_to_expr[binding->column_index] = nullptr;
  }
  return std::move(*ptr);
}

std::unique_ptr<Expression> CastCollect::VisitReplace(
  BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) {
  if (!BoundCastExpression::IsCast(expr)) {
    // Descend into non-cast function children so e.g. fn(col, other) still sees
    // "col"
    return nullptr;
  }
  auto& cast_child = BoundCastExpression::Child(expr);
  if (cast_child.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    // Descend into children so e.g. fn(col, other) still sees "col" and
    // registers a conflict
    return nullptr;
  }
  const auto& bound_col = downCast<BoundColumnRefExpression>(cast_child);
  const auto binding = Resolve(bound_col.Binding(), analyses, projections);
  if (!binding) {
    return nullptr;
  }
  auto& col_to_cast = binding->analysis.col_to_expr;

  if (auto it = col_to_cast.find(binding->column_index);
      it == col_to_cast.end()) {
    // Only a top-level projection cast starts a candidate.
    if (top_level_casts.count(&expr)) {
      col_to_cast.emplace(binding->column_index, &expr);
      binding->analysis.worth_pushing.insert(binding->column_index);
    }
  } else if (it->second == nullptr ||
             it->second->GetReturnType() != expr.GetReturnType() ||
             BoundCastExpression::IsTryCast(downCast<BoundFunctionExpression>(
               *it->second)) != BoundCastExpression::IsTryCast(expr)) {
    // Different target type, or already a conflict.
    // If reader can push CAST but not TRY_CAST or vice versa, we can't
    // pretend thery are the same
    it->second = nullptr;
  }

  return std::move(*ptr);
}

std::unique_ptr<Expression> CastReplace::VisitReplace(
  BoundColumnRefExpression& expr, std::unique_ptr<Expression>* ptr) {
  const auto binding = Resolve(expr.Binding(), analyses, projections);
  if (!binding) {
    return std::move(*ptr);
  }

  const auto& [analysis, column_index, projection, projection_column_index] =
    *binding;
  if (CanPushdownColumn(analysis, column_index)) {
    const LogicalType return_type =
      analysis.get.returned_types[analysis.StorageIndex(column_index)];
    expr.SetReturnType(return_type);
    // LogicalProjection types are resolved by calling
    // LogicalProjection::ResolveTypes, so we need to check whether types in
    // projection have been resolved, and updated them only if needed.
    if (projection != nullptr && !projection->types.empty()) {
      projection->types[projection_column_index] = return_type;
    }
  }

  return std::move(*ptr);
}

std::unique_ptr<Expression> CastReplace::VisitReplace(
  BoundFunctionExpression& expr, std::unique_ptr<Expression>* ptr) {
  if (!BoundCastExpression::IsCast(expr)) {
    return nullptr;
  }
  if (BoundCastExpression::Child(expr).GetExpressionType() !=
      ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;  // Same as in ScalarFnCollect::VisitReplace
  }
  auto& bound_col_base = BoundCastExpression::ChildMutable(expr);
  const auto& bound_col = downCast<BoundColumnRefExpression>(*bound_col_base);
  const auto binding = Resolve(bound_col.Binding(), analyses, projections);
  if (!binding) {
    return nullptr;
  }

  const auto& [analysis, column_index, projection, projection_column_index] =
    *binding;
  if (!CanPushdownColumn(analysis, column_index)) {
    return std::move(*ptr);
  }

  const LogicalType return_type =
    analysis.get.returned_types[analysis.StorageIndex(column_index)];
  bound_col_base->SetReturnType(return_type);
  // Same as in CastReplace::VisitReplace(BoundColumnRefExpression)
  if (projection != nullptr && !projection->types.empty()) {
    projection->types[projection_column_index] = return_type;
  }
  return std::move(bound_col_base);
}

CastCollect::CastCollect(Analyses& analyses, const Projections& projections)
  : analyses(analyses), projections(projections) {}

CastReplace::CastReplace(Analyses& analyses, const Projections& projections)
  : analyses(analyses), projections(projections) {}

bool CanPushdownColumn(const GetAnalysis& analysis, ProjectionIndex idx) {
  const auto it = analysis.col_to_expr.find(idx);
  return it != analysis.col_to_expr.end() && it->second != nullptr;
}

void KeepColumns(LogicalOperator& op, Analyses& analyses,
                 const Projections& projections) {
  for (const auto& column : op.GetColumnBindings()) {
    if (const auto binding = Resolve(column, analyses, projections)) {
      binding->analysis.col_to_expr[binding->column_index] = nullptr;
    }
  }
}

void CollectGetFilters(LogicalOperatorVisitor& collect, GetAnalysis& analysis,
                       ClientContext& context, bool casts) {
  auto& get = analysis.get;
  if (!get.table_filters.HasFilters()) {
    return;
  }
  D_ASSERT(get.table_filters.GetMultiColumnFilters().empty());
  const irs::containers::FlatHashSet<ProjectionIndex> projected(
    get.projection_ids.begin(), get.projection_ids.end());
  for (auto& entry : get.table_filters) {
    const auto column = entry.GetIndex();
    auto& filter = ExpressionFilter::GetExpressionFilter(entry.Filter(),
                                                         "CollectGetFilters");
    const auto seen = analysis.col_to_expr.find(column);
    const bool only_filtered =
      !projected.empty() && !projected.contains(column);
    const bool stays =
      seen != analysis.col_to_expr.end()
        ? !seen->second
        : casts || !only_filtered || !AppliesColumnFunction(*filter.expr);
    if (stays) {
      continue;
    }
    auto expr = filter.expr->Copy();
    if (!casts) {
      EmptinessAsLength(context, expr);
    }
    ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
      expr, [&](BoundReferenceExpression& reference,
                std::unique_ptr<Expression>& child) {
        child = std::make_unique<BoundColumnRefExpression>(
          reference.GetAlias(), reference.GetReturnType(),
          ColumnBinding(get.table_index, column));
      });
    collect.VisitExpression(&expr);
    analysis.filters.push_back(GetFilter{filter, column, std::move(expr)});
  }
}

void ReplaceGetFilters(LogicalOperatorVisitor& replace, GetAnalysis& analysis) {
  for (auto& filter : analysis.filters) {
    if (!CanPushdownColumn(analysis, filter.column)) {
      continue;
    }
    replace.VisitExpression(&filter.expr);
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      filter.expr, [&](BoundColumnRefExpression& column,
                       std::unique_ptr<Expression>& child) {
        child = std::make_unique<BoundReferenceExpression>(
          column.GetAlias(), column.GetReturnType(), idx_t(0));
      });
    filter.filter.expr = std::move(filter.expr);
  }
}

std::string PushedColumnName(const Expression& expr, const Identifier& column) {
  if (expr.IsFoldable()) {
    return absl::StrCat(column, " IS NOT NULL");
  }
  auto pushed = expr.Copy();
  downCast<BoundFunctionExpression>(*pushed).GetChildrenMutable()[0]->SetAlias(
    column);
  return pushed->ToString();
}

idx_t GetAnalysis::StorageIndex(ProjectionIndex idx) const {
  return get.GetColumnIds()[idx].GetPrimaryIndex();
}

}  // namespace duckdb
