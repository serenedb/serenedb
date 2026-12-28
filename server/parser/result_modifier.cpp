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

#include "server/parser/result_modifier.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/utils/meta/down_cast.hpp"

namespace duckdb {

bool ResultModifier::Equals(const ResultModifier& other) const {
  return type == other.type;
}

bool LimitModifier::Equals(const ResultModifier& other_p) const {
  if (!ResultModifier::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<LimitModifier>(other_p);
  if (limit_type != other.limit_type) {
    return false;
  }
  if (!ParsedExpression::Equals(limit, other.limit)) {
    return false;
  }
  if (!ParsedExpression::Equals(offset, other.offset)) {
    return false;
  }
  return true;
}

std::unique_ptr<ResultModifier> LimitModifier::Copy() const {
  auto copy = std::make_unique<LimitModifier>();
  copy->limit_type = limit_type;
  if (limit) {
    copy->limit = limit->Copy();
  }
  if (offset) {
    copy->offset = offset->Copy();
  }
  return std::move(copy);
}

bool DistinctModifier::Equals(const ResultModifier& other_p) const {
  if (!ResultModifier::Equals(other_p)) {
    return false;
  }
  return ParsedExpression::ListEquals(
    distinct_on_targets,
    downCast<DistinctModifier>(other_p).distinct_on_targets);
}

std::unique_ptr<ResultModifier> DistinctModifier::Copy() const {
  auto copy = std::make_unique<DistinctModifier>();
  for (auto& expr : distinct_on_targets) {
    copy->distinct_on_targets.push_back(expr->Copy());
  }
  return std::move(copy);
}

bool OrderModifier::Equals(const ResultModifier& other_p) const {
  if (!ResultModifier::Equals(other_p)) {
    return false;
  }
  return OrderByNode::ListEquals(orders,
                                 downCast<OrderModifier>(other_p).orders);
}

bool OrderModifier::Equals(const std::unique_ptr<OrderModifier>& left,
                           const std::unique_ptr<OrderModifier>& right) {
  if (left.get() == right.get()) {
    return true;
  }
  if (!left || !right) {
    return false;
  }
  return left->Equals(*right);
}

std::unique_ptr<ResultModifier> OrderModifier::Copy() const {
  auto copy = std::make_unique<OrderModifier>();
  copy->orders.reserve(orders.size());
  for (auto& order : orders) {
    copy->orders.emplace_back(order.type, order.null_order,
                              order.expression->Copy());
  }
  return std::move(copy);
}

bool OrderByNode::ListEquals(const std::vector<OrderByNode>& left,
                             const std::vector<OrderByNode>& right) {
  return absl::c_equal(
    left, right, [](const OrderByNode& a, const OrderByNode& b) {
      return a.type == b.type && a.null_order == b.null_order &&
             a.expression->Equals(*b.expression);
    });
}

std::string OrderByNode::ToString() const {
  const auto direction = [&]() -> std::string_view {
    switch (type) {
      case OrderType::ASCENDING:
        return " ASC";
      case OrderType::DESCENDING:
        return " DESC";
      default:
        return {};
    }
  }();
  const auto nulls = [&]() -> std::string_view {
    switch (null_order) {
      case OrderByNullType::NULLS_FIRST:
        return " NULLS FIRST";
      case OrderByNullType::NULLS_LAST:
        return " NULLS LAST";
      default:
        return {};
    }
  }();
  return absl::StrCat(expression->ToString(), direction, nulls);
}

}  // namespace duckdb
