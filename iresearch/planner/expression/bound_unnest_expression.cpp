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

#include "iresearch/planner/expression/bound_unnest_expression.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/hash.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundUnnestExpression::BoundUnnestExpression(LogicalType return_type)
  : Expression(ExpressionType::BOUND_UNNEST, ExpressionClass::BOUND_UNNEST,
               std::move(return_type)) {}

bool BoundUnnestExpression::IsFoldable() const { return false; }

std::string BoundUnnestExpression::ToString() const {
  return absl::StrCat("UNNEST(", child->ToString(), ")");
}

hash_t BoundUnnestExpression::NodeHash() const {
  hash_t result = Expression::NodeHash();
  return CombineHash(result, duckdb::Hash("unnest"));
}

bool BoundUnnestExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundUnnestExpression>(other_p);
  if (!Expression::Equals(*child, *other.child)) {
    return false;
  }
  return true;
}

std::unique_ptr<Expression> BoundUnnestExpression::Copy() const {
  auto copy = std::make_unique<BoundUnnestExpression>(return_type);
  copy->child = child->Copy();
  return std::move(copy);
}

}  // namespace duckdb
