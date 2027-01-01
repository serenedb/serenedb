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

#include "server/parser/parsed_expression.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/parsed_expression_iterator.hpp"

namespace duckdb {

bool ParsedExpression::IsAggregate() const {
  return ParsedExpressionIterator::AnyChild(
    *this, [](const ParsedExpression& child) { return child.IsAggregate(); });
}

bool ParsedExpression::IsWindow() const {
  return ParsedExpressionIterator::AnyChild(
    *this, [](const ParsedExpression& child) { return child.IsWindow(); });
}

bool ParsedExpression::IsScalar() const {
  return ParsedExpressionIterator::AllChild(
    *this, [](const ParsedExpression& child) { return child.IsScalar(); });
}

bool ParsedExpression::HasParameter() const {
  return ParsedExpressionIterator::AnyChild(
    *this, [](const ParsedExpression& child) { return child.HasParameter(); });
}

bool ParsedExpression::HasSubquery() const {
  return ParsedExpressionIterator::AnyChild(
    *this, [](const ParsedExpression& child) { return child.HasSubquery(); });
}

hash_t ParsedExpression::Hash() const { return absl::HashOf(*this); }

idx_t ParsedExpression::CountNodes(const idx_t limit) const {
  StackDepth::Check();
  idx_t nodes = 1;
  if (nodes > limit) {
    return nodes;
  }
  for (const auto& child : Children()) {
    nodes += child.CountNodes(limit - nodes);
    if (nodes > limit) {
      break;
    }
  }
  return nodes;
}

bool ParsedExpression::Equals(const BaseExpression& other) const {
  return BaseExpression::Equals(other) &&
         Equals(static_cast<const ParsedExpression&>(other));
}

bool ParsedExpression::Equals(const std::unique_ptr<ParsedExpression>& left,
                              const std::unique_ptr<ParsedExpression>& right) {
  if (left.get() == right.get()) {
    return true;
  }
  if (!left || !right) {
    return false;
  }
  return left->Equals(*right);
}

bool ParsedExpression::ListEquals(
  const std::vector<std::unique_ptr<ParsedExpression>>& left,
  const std::vector<std::unique_ptr<ParsedExpression>>& right) {
  return absl::c_equal(
    left, right, [](const auto& a, const auto& b) { return a->Equals(*b); });
}

bool ParsedExpression::NamedListEquals(
  const std::vector<std::unique_ptr<ParsedExpression>>& left,
  const std::vector<std::unique_ptr<ParsedExpression>>& right) {
  return absl::c_equal(left, right, [](const auto& a, const auto& b) {
    return a->Equals(*b) && (a->GetAlias() == b->GetAlias() ||
                             a->GetColumnName() == b->GetColumnName());
  });
}

}  // namespace duckdb
