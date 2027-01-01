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

#include "server/parser/expression_util.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

bool ExpressionUtil::ListEquals(
  const std::vector<std::unique_ptr<Expression>>& a,
  const std::vector<std::unique_ptr<Expression>>& b) {
  return absl::c_equal(a, b, [](const auto& left, const auto& right) {
    return left->Equals(*right);
  });
}

bool ExpressionUtil::SetEquals(
  const std::vector<std::unique_ptr<Expression>>& a,
  const std::vector<std::unique_ptr<Expression>>& b) {
  if (a.size() != b.size()) {
    return false;
  }
  idx_t begin = 0;
  idx_t end = a.size();
  while (begin < end && a[begin]->Equals(*b[begin])) {
    begin++;
  }
  while (begin + 1 < end && a[end - 1]->Equals(*b[end - 1])) {
    end--;
  }
  if (end - begin < 2) {
    return begin == end;
  }
  if (end - begin == 2) {
    return a[begin]->Equals(*b[end - 1]) && a[end - 1]->Equals(*b[begin]);
  }
  // we create a map of expression -> count for the left side
  // we keep the count because the same expression can occur multiple times
  // (e.g. "1 AND 1" is legal) in this case we track the following value:
  // map["Constant(1)"] = 2
  irs::containers::FlatHashMap<ExpressionKey<Expression>, idx_t> map;
  for (idx_t i = begin; i < end; i++) {
    map[ExpressionKey(*a[i])]++;
  }
  // now on the right side we reduce the counts again
  // if the conjunctions are identical, all the counts will be 0 after the
  for (idx_t i = begin; i < end; i++) {
    auto entry = map.find(ExpressionKey(*b[i]));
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
