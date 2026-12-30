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

#include "server/planner/expression/columnref.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/hash.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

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

void AppendColumnRefs(std::vector<std::unique_ptr<Expression>>& to,
                      TableIndex index, std::span<const LogicalType> types) {
  irs::containers::ReserveMore(to, types.size());
  for (idx_t i = 0; i < types.size(); i++) {
    to.push_back(std::make_unique<BoundColumnRefExpression>(
      types[i], ColumnBinding(index, ProjectionIndex(i))));
  }
}

void AppendColumnRefs(std::vector<std::unique_ptr<Expression>>& to,
                      TableIndex index,
                      std::span<const std::unique_ptr<Expression>> sources) {
  irs::containers::ReserveMore(to, sources.size());
  for (idx_t i = 0; i < sources.size(); i++) {
    to.push_back(std::make_unique<BoundColumnRefExpression>(
      sources[i]->GetReturnType(), ColumnBinding(index, ProjectionIndex(i))));
  }
}

void AppendColumnRefs(std::vector<std::unique_ptr<Expression>>& to,
                      std::span<const ColumnBinding> bindings,
                      std::span<const LogicalType> types) {
  D_ASSERT(bindings.size() <= types.size());
  irs::containers::ReserveMore(to, bindings.size());
  for (idx_t i = 0; i < bindings.size(); i++) {
    to.push_back(
      std::make_unique<BoundColumnRefExpression>(types[i], bindings[i]));
  }
}

}  // namespace duckdb
