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

#include "iresearch/iceberg/planning/pruning/iceberg_table_filter.hpp"

#include "iresearch/function/scalar/struct_utils.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

static std::unique_ptr<Expression> CreateReferenceExpression(
  const LogicalType& type) {
  return std::make_unique<BoundReferenceExpression>(type, 0ULL);
}

static void AppendColumnPath(const ColumnIndex& column_index,
                             std::vector<idx_t>& path) {
  irs::containers::ReserveMore(path, column_index.GetChildIndexes().size());
  for (auto& child_index : column_index.GetChildIndexes()) {
    path.push_back(child_index.GetPrimaryIndex());
    AppendColumnPath(child_index, path);
  }
}

static std::vector<idx_t> GetColumnPath(const ColumnIndex& column_index) {
  column_index.VerifySinglePath();
  std::vector<idx_t> path;
  AppendColumnPath(column_index, path);
  return path;
}

static bool TryGetFilterPath(const Expression& expr, std::vector<idx_t>& path) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
    case ExpressionClass::BOUND_COLUMN_REF:
      return true;
    case ExpressionClass::BOUND_FUNCTION: {
      auto& func = downCast<BoundFunctionExpression>(expr);
      idx_t child_idx;
      if (!TryGetStructExtractChildIndex(func, child_idx) ||
          func.GetChildren().empty()) {
        return false;
      }
      if (!TryGetFilterPath(*func.GetChildren()[0], path)) {
        return false;
      }
      path.push_back(child_idx);
      return true;
    }
    default:
      return false;
  }
}

enum class FilterPathMatch : uint8_t {
  NONE,
  MATCH,
  OTHER,
};

static FilterPathMatch GetFilterPathMatch(const Expression& expr,
                                          const std::vector<idx_t>& path) {
  std::vector<idx_t> expr_path;
  if (TryGetFilterPath(expr, expr_path)) {
    return expr_path == path ? FilterPathMatch::MATCH : FilterPathMatch::OTHER;
  }
  auto result = FilterPathMatch::NONE;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    if (result == FilterPathMatch::OTHER) {
      return;
    }
    auto child_result = GetFilterPathMatch(child, path);
    if (child_result == FilterPathMatch::OTHER) {
      result = FilterPathMatch::OTHER;
    } else if (child_result == FilterPathMatch::MATCH) {
      result = FilterPathMatch::MATCH;
    }
  });
  return result;
}

static bool MatchesFilterPath(const Expression& expr,
                              const std::vector<idx_t>& path) {
  std::vector<idx_t> expr_path;
  return TryGetFilterPath(expr, expr_path) && expr_path == path;
}

static void ReplaceFilterPathExpressions(std::unique_ptr<Expression>& expr,
                                         const std::vector<idx_t>& path) {
  if (MatchesFilterPath(*expr, path)) {
    expr = CreateReferenceExpression(expr->GetReturnType());
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReplaceFilterPathExpressions(child, path);
    });
}

static std::unique_ptr<Expression> ExtractFilterExpressionForPath(
  const Expression& expr, const std::vector<idx_t>& path) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& func = downCast<BoundFunctionExpression>(expr);
    if (func.Function().GetName() == OptionalFilterScalarFun::NAME &&
        func.BindInfo()) {
      auto& data = downCast<OptionalFilterFunctionData>(*func.BindInfo());
      return data.child_filter_expr
               ? ExtractFilterExpressionForPath(*data.child_filter_expr, path)
               : nullptr;
    }
    if (func.Function().GetName() == SelectivityOptionalFilterScalarFun::NAME &&
        func.BindInfo()) {
      auto& data =
        downCast<SelectivityOptionalFilterFunctionData>(*func.BindInfo());
      return data.child_filter_expr
               ? ExtractFilterExpressionForPath(*data.child_filter_expr, path)
               : nullptr;
    }
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
      expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    auto& conjunction = downCast<BoundConjunctionExpression>(expr);
    auto result = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND);
    for (auto& child : conjunction.GetChildren()) {
      auto extracted_child = ExtractFilterExpressionForPath(*child, path);
      if (extracted_child) {
        result->GetChildrenMutable().push_back(std::move(extracted_child));
      }
    }
    if (result->GetChildren().empty()) {
      return nullptr;
    }
    if (result->GetChildren().size() == 1) {
      return std::move(result->GetChildrenMutable()[0]);
    }
    return std::move(result);
  }
  if (GetFilterPathMatch(expr, path) != FilterPathMatch::MATCH) {
    return nullptr;
  }
  auto result = expr.Copy();
  ReplaceFilterPathExpressions(result, path);
  return result;
}

}  // namespace

std::unique_ptr<ExpressionFilter> IcebergTableFilters::GetFilterForColumnIndex(
  const ColumnIndex& column_index) const {
  auto filter = TryGetFilterByColumnIndex(column_index);
  if (!filter && column_index.HasChildren()) {
    // Filters on struct fields can be registered for the top-level column. The
    // path extraction below ensures that we only return the part of the parent
    // filter that targets the requested field.
    filter =
      TryGetFilterByColumnIndex(ColumnIndex(column_index.GetPrimaryIndex()));
  }
  if (!filter) {
    return nullptr;
  }

  auto path = GetColumnPath(column_index);
  if (path.empty()) {
    return filter->Copy();
  }

  auto child_expr = ExtractFilterExpressionForPath(*filter->expr, path);
  if (!child_expr) {
    return nullptr;
  }
  return std::make_unique<ExpressionFilter>(std::move(child_expr));
}

}  // namespace duckdb
