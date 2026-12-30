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

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {
namespace {

static std::unique_ptr<Expression> CreateReferenceExpression(
  const LogicalType& type) {
  return std::make_unique<BoundReferenceExpression>(type, 0ULL);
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
                                          std::span<const ColumnIndex> path) {
  std::vector<idx_t> expr_path;
  if (TryGetFilterPath(expr, expr_path)) {
    const auto matches =
      absl::c_equal(expr_path, path, [](idx_t index, const ColumnIndex& child) {
        return index == child.GetPrimaryIndex();
      });
    return matches ? FilterPathMatch::MATCH : FilterPathMatch::OTHER;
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

static void ReplaceFilterPathExpressions(std::unique_ptr<Expression>& expr) {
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

static std::unique_ptr<Expression> ExtractFilterExpressionForPath(
  const Expression& expr, std::span<const ColumnIndex> path) {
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
  ReplaceFilterPathExpressions(result);
  return result;
}

}  // namespace

void IcebergTableFilters::BindPartitionFilters(
  const IcebergTableMetadata& metadata, const IcebergTableSchema& schema) {
  if (!HasFilters() ||
      absl::c_none_of(metadata.partition_specs, [](const auto& spec) {
        return !spec.second.fields.empty();
      })) {
    return;
  }
  const auto& sources = schema.GetSourceIdMap();
  for (const auto& [_, spec] : metadata.partition_specs) {
    for (const auto& field : spec.fields) {
      auto [it, inserted] = partition_filters.try_emplace(field.source_id);
      if (!inserted) {
        continue;
      }
      const auto source = sources.find(field.source_id);
      if (source == sources.end()) {
        continue;
      }
      const auto& index = source->second;
      auto filter = TryGetFilterByColumnIndex(index);
      if (!filter && index.HasChildren()) {
        filter =
          TryGetFilterByColumnIndex(ColumnIndex(index.GetPrimaryIndex()));
      }
      if (!filter) {
        continue;
      }
      auto& bound = it->second;
      if (index.HasChildren()) {
        auto expr = ExtractFilterExpressionForPath(*filter->expr,
                                                   index.GetChildIndexes());
        if (!expr) {
          continue;
        }
        bound.extracted = std::make_unique<ExpressionFilter>(std::move(expr));
        filter = bound.extracted.get();
      }
      bound.filter = filter.get();
      bound.column =
        &IcebergTableSchema::GetFromColumnIndex(schema.columns, index, 0);
    }
  }
}

}  // namespace duckdb
