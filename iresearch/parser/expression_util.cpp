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

#include "iresearch/parser/expression_util.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

bool ExpressionUtil::ListEquals(
  std::span<const std::unique_ptr<Expression>> a,
  std::span<const std::unique_ptr<Expression>> b) {
  return absl::c_equal(a, b, [](const auto& left, const auto& right) {
    return left->Equals(*right);
  });
}

bool ExpressionUtil::SetEquals(std::span<const std::unique_ptr<Expression>> a,
                               std::span<const std::unique_ptr<Expression>> b) {
  if (a.size() != b.size()) {
    return false;
  }
  // we create a map of expression -> count for the left side
  // we keep the count because the same expression can occur multiple times
  // (e.g. "1 AND 1" is legal) in this case we track the following value:
  // map["Constant(1)"] = 2
  hashed_expression_map_t<Expression, idx_t> map;
  for (auto& expr : a) {
    map[{*expr, expr->Hash()}]++;
  }
  // now on the right side we reduce the counts again
  // if the conjunctions are identical, all the counts will be 0 after the
  for (auto& expr : b) {
    auto entry = map.find(HashedExpression<Expression>{*expr, expr->Hash()});
    // first we check if we can find the expression in the map at all
    if (entry == map.end()) {
      return false;
    }
    // if we found it we check the count; if the count is already 0 we return
    // false this happens if e.g. the left side contains "1 AND X", and the
    // right side contains "1 AND 1" "1" is contained in the map, however, the
    // right side contains the expression twice hence we know the children are
    // not identical in this case because the LHS and RHS have a different count
    // for the Constant(1) expression
    if (entry->second == 0) {
      return false;
    }
    entry->second--;
  }
  return true;
}

}  // namespace duckdb
