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

#include "iresearch/planner/expression/bound_reference_expression.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/main/config.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

BoundReferenceExpression::BoundReferenceExpression(Identifier alias,
                                                   LogicalType type,
                                                   idx_t index)
  : Expression(ExpressionType::BOUND_REF, ExpressionClass::BOUND_REF,
               std::move(type)),
    index(index) {
  this->alias = std::move(alias);
}
BoundReferenceExpression::BoundReferenceExpression(LogicalType type,
                                                   storage_t index)
  : BoundReferenceExpression(Identifier(), std::move(type), index) {}

std::string BoundReferenceExpression::ToString() const {
#ifdef DEBUG
  if (RuntimeOptions::debug_print_bindings) {
    return absl::StrCat("#", index, " (", return_type.ToString(), ")");
  }
#endif
  if (!alias.empty()) {
    return alias.GetIdentifierName();
  }
  return absl::StrCat("#", index);
}

bool BoundReferenceExpression::Equals(const BaseExpression& other_p) const {
  if (!Expression::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<BoundReferenceExpression>(other_p);
  return other.index == index;
}

absl::HashState BoundReferenceExpression::HashNode(
  absl::HashState state) const {
  return absl::HashState::combine(Expression::HashNode(std::move(state)),
                                  index);
}

std::unique_ptr<Expression> BoundReferenceExpression::Copy() const {
  return std::make_unique<BoundReferenceExpression>(alias, return_type, index);
}

}  // namespace duckdb
