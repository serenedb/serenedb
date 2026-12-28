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
#include "server/parser/expression/list.hpp"
#include "server/parser/parsed_expression_iterator.hpp"

namespace duckdb {

bool ParsedExpression::IsAggregate() const {
  bool is_aggregate = false;
  ParsedExpressionIterator::EnumerateChildren(
    *this, [&](const ParsedExpression& child) {
      is_aggregate |= child.IsAggregate();
    });
  return is_aggregate;
}

bool ParsedExpression::IsWindow() const {
  bool is_window = false;
  ParsedExpressionIterator::EnumerateChildren(
    *this,
    [&](const ParsedExpression& child) { is_window |= child.IsWindow(); });
  return is_window;
}

bool ParsedExpression::IsScalar() const {
  bool is_scalar = true;
  ParsedExpressionIterator::EnumerateChildren(
    *this, [&](const ParsedExpression& child) {
      if (!child.IsScalar()) {
        is_scalar = false;
      }
    });
  return is_scalar;
}

bool ParsedExpression::HasParameter() const {
  bool has_parameter = false;
  ParsedExpressionIterator::EnumerateChildren(
    *this, [&](const ParsedExpression& child) {
      has_parameter |= child.HasParameter();
    });
  return has_parameter;
}

bool ParsedExpression::HasSubquery() const {
  bool has_subquery = false;
  ParsedExpressionIterator::EnumerateChildren(
    *this, [&](const ParsedExpression& child) {
      has_subquery |= child.HasSubquery();
    });
  return has_subquery;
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
