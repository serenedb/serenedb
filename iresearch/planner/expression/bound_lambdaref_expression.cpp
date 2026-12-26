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

#include "iresearch/planner/expression/bound_lambdaref_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/types/hash.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundLambdaRefExpression::BoundLambdaRefExpression(Identifier alias_p,
                                                   LogicalType type,
                                                   ColumnBinding binding,
                                                   idx_t lambda_idx,
                                                   idx_t depth)
  : Expression(ExpressionType::BOUND_LAMBDA_REF,
               ExpressionClass::BOUND_LAMBDA_REF, std::move(type)),
    binding(binding),
    lambda_idx(lambda_idx),
    depth(depth) {
  this->alias = std::move(alias_p);
}

BoundLambdaRefExpression::BoundLambdaRefExpression(LogicalType type,
                                                   ColumnBinding binding,
                                                   idx_t lambda_idx,
                                                   idx_t depth)
  : BoundLambdaRefExpression(Identifier(), std::move(type), binding, lambda_idx,
                             depth) {}

std::unique_ptr<Expression> BoundLambdaRefExpression::Copy() const {
  return std::make_unique<BoundLambdaRefExpression>(alias, return_type, binding,
                                                    lambda_idx, depth);
}

hash_t BoundLambdaRefExpression::NodeHash() const {
  auto result = Expression::NodeHash();
  result = CombineHash(result, duckdb::Hash<uint64_t>(lambda_idx));
  result =
    CombineHash(result, duckdb::Hash<ProjectionIndex>(binding.column_index));
  result = CombineHash(result, duckdb::Hash<TableIndex>(binding.table_index));
  return CombineHash(result, duckdb::Hash<uint64_t>(depth));
}

bool BoundLambdaRefExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundLambdaRefExpression>(other_p);
  return other.binding == binding && other.lambda_idx == lambda_idx &&
         other.depth == depth;
}

std::string BoundLambdaRefExpression::ToString() const {
  if (!alias.empty()) {
    return alias.GetIdentifierName();
  }
  return absl::StrCat("#[", binding.table_index.index, ".",
                      binding.column_index.GetIndex(), ".", lambda_idx, "]");
}

}  // namespace duckdb
