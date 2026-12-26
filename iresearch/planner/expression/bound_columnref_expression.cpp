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

#include "iresearch/planner/expression/bound_columnref_expression.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/types/hash.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundColumnRefExpression::BoundColumnRefExpression(Identifier alias_p,
                                                   LogicalType type,
                                                   ColumnBinding binding,
                                                   idx_t depth)
  : Expression(ExpressionType::BOUND_COLUMN_REF,
               ExpressionClass::BOUND_COLUMN_REF, std::move(type)),
    binding(binding),
    depth(depth) {
  this->alias = std::move(alias_p);
}

BoundColumnRefExpression::BoundColumnRefExpression(LogicalType type,
                                                   ColumnBinding binding,
                                                   idx_t depth)
  : BoundColumnRefExpression(Identifier(), std::move(type), binding, depth) {}

std::unique_ptr<Expression> BoundColumnRefExpression::Copy() const {
  auto copy = std::make_unique<BoundColumnRefExpression>(alias, return_type,
                                                         binding, depth);
  copy->rewrite_guard = rewrite_guard;
  return std::move(copy);
}

hash_t BoundColumnRefExpression::NodeHash() const {
  auto result = Expression::NodeHash();
  result =
    CombineHash(result, duckdb::Hash<ProjectionIndex>(binding.column_index));
  result = CombineHash(result, duckdb::Hash<TableIndex>(binding.table_index));
  return CombineHash(result, duckdb::Hash<uint64_t>(depth));
}

bool BoundColumnRefExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundColumnRefExpression>(other_p);
  return other.binding == binding && other.depth == depth;
}

Identifier BoundColumnRefExpression::GetName() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return Identifier(
      absl::StrCat(binding.ToString(), " (", return_type.ToString(), ")"));
  }
#endif
  return Expression::GetName();
}

std::string BoundColumnRefExpression::ToString() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return binding.ToString();
  }
#endif
  if (!alias.empty()) {
    return alias.GetIdentifierName();
  }
  return binding.ToString();
}

}  // namespace duckdb
