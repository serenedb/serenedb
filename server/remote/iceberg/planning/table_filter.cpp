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

#include "server/remote/iceberg/planning/table_filter.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {
namespace {

std::unique_ptr<Expression> CreateReferenceExpression(const LogicalType& type) {
  return std::make_unique<BoundReferenceExpression>(type, 0ULL);
}

bool TryGetColumnPath(const ColumnIndex& column_index,
                      std::vector<idx_t>& path) {
  const auto& children = column_index.GetChildIndexes();
  path.reserve(children.size());
  for (const auto& child : children) {
    if (!child.HasPrimaryIndex() || child.HasChildren()) {
      return false;
    }
    path.push_back(child.GetPrimaryIndex());
  }
  return column_index.HasPrimaryIndex();
}

bool TryGetFilterPath(const Expression& expr, std::vector<idx_t>& path) {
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

FilterPathMatch GetFilterPathMatch(const Expression& expr,
                                   std::span<const idx_t> path) {
  std::vector<idx_t> expr_path;
  if (TryGetFilterPath(expr, expr_path)) {
    return absl::c_equal(expr_path, path) ? FilterPathMatch::MATCH
                                          : FilterPathMatch::OTHER;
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

void ReplaceFilterPathExpressions(std::unique_ptr<Expression>& expr) {
  std::vector<idx_t> path;
  if (TryGetFilterPath(*expr, path)) {
    expr = CreateReferenceExpression(expr->GetReturnType());
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReplaceFilterPathExpressions(child);
    });
}

std::unique_ptr<Expression> ExtractFilterExpressionForPath(
  const Expression& expr, std::span<const idx_t> path) {
  if (ExpressionFilter::IsRootOptionalExpression(expr)) {
    const auto child = ExpressionFilter::GetOptionalFilterChild(expr);
    return child ? ExtractFilterExpressionForPath(*child, path) : nullptr;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
      expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    auto& conjunction = downCast<BoundConjunctionExpression>(expr);
    std::vector<std::unique_ptr<Expression>> extracted;
    for (auto& child : conjunction.GetChildren()) {
      auto extracted_child = ExtractFilterExpressionForPath(*child, path);
      if (extracted_child) {
        extracted.push_back(std::move(extracted_child));
      }
    }
    if (extracted.empty()) {
      return nullptr;
    }
    return BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                              std::move(extracted));
  }
  if (GetFilterPathMatch(expr, path) != FilterPathMatch::MATCH) {
    return nullptr;
  }
  auto result = expr.Copy();
  ReplaceFilterPathExpressions(result);
  return result;
}

}  // namespace

std::unique_ptr<ExpressionFilter> IcebergTableFilters::GetFilterForColumnIndex(
  const ColumnIndex& column_index) const {
  std::vector<idx_t> path;
  if (!TryGetColumnPath(column_index, path)) {
    return nullptr;
  }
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
