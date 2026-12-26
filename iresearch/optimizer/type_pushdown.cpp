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

#include "iresearch/optimizer/type_pushdown.hpp"

#include <absl/algorithm/container.h>

#include <memory>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/projection_index.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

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

static bool TakesPushdown(const LogicalGet& get, bool casts) {
  return casts ? get.function.TakesPushedCasts()
               : get.function.projection_expression_pushdown != nullptr;
}

void FindGetsAndProjections(LogicalOperator& op, Analyses& analyses,
                            Projections& projections, bool casts,
                            optional_ptr<const LogicalOperator> parent) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET: {
      if (auto& get = op.Cast<LogicalGet>(); TakesPushdown(get, casts)) {
        analyses.emplace(get.table_index, GetAnalysis{get, {}});
      }
      break;
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      LogicalProjection& projection = op.Cast<LogicalProjection>();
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
        if (auto& limit = child.Cast<LogicalLimit>();
            limit.children.size() == 1 &&
            limit.children[0]->type == LogicalOperatorType::LOGICAL_GET) {
          get = &limit.children[0]->Cast<LogicalGet>();
        }
      } else if (child.type == LogicalOperatorType::LOGICAL_GET) {
        get = &child.Cast<LogicalGet>();
      }

      if (get != nullptr && TakesPushdown(*get, casts)) {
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
    binding = inner->Cast<BoundColumnRefExpression>().Binding();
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
  auto& projection = op.Cast<LogicalProjection>();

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
  const auto& bound_col = cast_child.Cast<BoundColumnRefExpression>();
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
      binding->analysis.every_row.insert(binding->column_index);
    }
  } else if (it->second == nullptr ||
             it->second->GetReturnType() != expr.GetReturnType() ||
             BoundCastExpression::IsTryCast(
               it->second->Cast<BoundFunctionExpression>()) !=
               BoundCastExpression::IsTryCast(expr)) {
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
  const auto& bound_col = bound_col_base->Cast<BoundColumnRefExpression>();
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

static void ReferencesToColumns(std::unique_ptr<Expression>& expr,
                                const std::vector<ProjectionIndex>& columns,
                                TableIndex table_index) {
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF) {
    auto& reference = expr->Cast<BoundReferenceExpression>();
    D_ASSERT(reference.Index() < columns.size());
    expr = std::make_unique<BoundColumnRefExpression>(
      reference.GetReturnType(),
      ColumnBinding(table_index, columns[reference.Index()]));
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReferencesToColumns(child, columns, table_index);
    });
}

static void ColumnsToReferences(std::unique_ptr<Expression>& expr,
                                const std::vector<ProjectionIndex>& columns,
                                TableIndex table_index) {
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    auto& column = expr->Cast<BoundColumnRefExpression>();
    const auto binding = column.Binding();
    D_ASSERT(binding.table_index == table_index);
    const auto position =
      std::find(columns.begin(), columns.end(), binding.column_index);
    D_ASSERT(position != columns.end());
    expr = std::make_unique<BoundReferenceExpression>(
      column.GetReturnType(), NumericCast<idx_t>(position - columns.begin()));
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ColumnsToReferences(child, columns, table_index);
    });
}

static void EmptinessAsLength(ClientContext& context,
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

static bool OnlyFiltersRead(const LogicalGet& get,
                            ProjectionIndex column_index) {
  auto& projection_ids = get.projection_ids;
  return !projection_ids.empty() &&
         std::find(projection_ids.begin(), projection_ids.end(),
                   column_index) == projection_ids.end();
}

void CollectGetFilters(LogicalOperatorVisitor& collect, GetAnalysis& analysis,
                       ClientContext& context, bool casts) {
  auto& get = analysis.get;
  const auto add = [&](ExpressionFilter& filter,
                       std::vector<ProjectionIndex> columns) {
    for (auto column : columns) {
      if (!OnlyFiltersRead(get, column)) {
        analysis.col_to_expr.try_emplace(column, nullptr);
      }
    }
    auto expr = filter.expr->Copy();
    if (!casts) {
      EmptinessAsLength(context, expr);
    }
    ReferencesToColumns(expr, columns, get.table_index);
    collect.VisitExpression(&expr);
    analysis.filters.push_back(
      GetFilter{filter, std::move(columns), std::move(expr)});
  };
  for (auto& entry : get.table_filters) {
    add(ExpressionFilter::GetExpressionFilter(entry.Filter(),
                                              "CollectGetFilters"),
        {entry.GetIndex()});
  }
  for (auto& multi_column_filter : get.table_filters.GetMultiColumnFilters()) {
    auto& filter = ExpressionFilter::GetExpressionFilter(*multi_column_filter,
                                                         "CollectGetFilters");
    add(filter, filter.column_indexes);
  }
}

void ReplaceGetFilters(LogicalOperatorVisitor& replace, GetAnalysis& analysis) {
  for (auto& filter : analysis.filters) {
    if (std::any_of(filter.columns.begin(), filter.columns.end(),
                    [&](ProjectionIndex column) {
                      return CanPushdownColumn(analysis, column);
                    })) {
      replace.VisitExpression(&filter.expr);
      ColumnsToReferences(filter.expr, filter.columns,
                          analysis.get.table_index);
      filter.filter.expr = std::move(filter.expr);
    }
  }
}

idx_t GetAnalysis::StorageIndex(ProjectionIndex idx) const {
  return get.GetColumnIds()[idx].GetPrimaryIndex();
}

bool GetAnalysis::ListedOnce(ProjectionIndex idx) const {
  return absl::c_count_if(get.GetColumnIds(),
                          [column = StorageIndex(idx)](const auto& listed) {
                            return listed.GetPrimaryIndex() == column;
                          }) == 1;
}

}  // namespace duckdb
