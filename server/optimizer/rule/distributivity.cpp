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

#include "server/optimizer/rule/distributivity.hpp"

#include <algorithm>
#include <functional>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/expression_rewriter.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/filter.hpp"

namespace duckdb {
namespace {

struct CommonTerm {
  std::reference_wrapper<const Expression> expr;
  //! Its place in each of the branches seen so far
  std::vector<idx_t> places;
};

idx_t FindSmallBranch(
  const std::vector<std::unique_ptr<Expression>>& branches) {
  for (idx_t limit = 1;; limit *= 2) {
    for (idx_t i = 0; i < branches.size(); i++) {
      if (branches[i]->CountNodes(limit) <= limit) {
        return i;
      }
    }
  }
}

template<typename F>
void ForEachTerm(const Expression& branch, F&& callback) {
  if (branch.GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
    callback(branch, 0);
    return;
  }
  const auto& terms =
    downCast<BoundConjunctionExpression>(branch).GetChildren();
  for (idx_t i = 0; i < terms.size(); i++) {
    callback(*terms[i], i);
  }
}

std::vector<std::unique_ptr<Expression>> TakeTerms(
  std::unique_ptr<Expression>& branch, std::span<const CommonTerm> common,
  idx_t seen) {
  std::vector<std::unique_ptr<Expression>> result;
  if (branch->GetExpressionType() != ExpressionType::CONJUNCTION_AND) {
    D_ASSERT(common.size() == 1);
    result.push_back(std::move(branch));
    return result;
  }
  auto& terms =
    downCast<BoundConjunctionExpression>(*branch).GetChildrenMutable();
  result.reserve(common.size());
  for (const auto& term : common) {
    result.push_back(std::move(terms[term.places[seen]]));
  }
  std::erase(terms, nullptr);
  if (terms.size() < 2) {
    branch = terms.empty() ? nullptr : std::move(terms[0]);
  }
  return result;
}

}  // namespace

std::unique_ptr<Expression> DistributivityRule::Apply(
  ExpressionRewriter& rewriter, LogicalOperator& op,
  ExpressionBindings& bindings, bool& changes_made, bool is_root) const {
  auto& initial_or = downCast<BoundConjunctionExpression>(bindings[0].get());
  if (initial_or.GetRewriteGuard() == RewriteGuard::FIXED_CHILDREN) {
    return nullptr;
  }

  // we want to find expressions that occur in each of the children of the OR
  // i.e. (X AND A) OR (X AND B) => X occurs in all branches
  const bool merge_volatile =
    rewriter.InRootConjunction() &&
    (op.type == LogicalOperatorType::LOGICAL_FILTER ||
     op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
     op.type == LogicalOperatorType::LOGICAL_ANY_JOIN);
  const auto& branches = initial_or.GetChildren();
  const idx_t first_branch = FindSmallBranch(branches);
  std::vector<CommonTerm> candidates;
  SubexpressionMap<Expression, optional_idx> candidate_positions;
  idx_t left_out = 0;
  ForEachTerm(*branches[first_branch],
              [&](const Expression& term, idx_t place) {
                if (!merge_volatile && term.IsVolatile()) {
                  left_out++;
                  return;
                }
                auto& position = candidate_positions[term];
                if (!position.IsValid()) {
                  position = candidates.size();
                  candidates.emplace_back(term, std::vector{place});
                }
              });
  idx_t smallest = candidates.size() + left_out;
  idx_t largest = smallest;
  idx_t branches_seen = 1;
  for (idx_t i = 0; i < branches.size(); i++) {
    if (i == first_branch) {
      continue;
    }
    idx_t common = 0;
    idx_t uncommon = 0;
    ForEachTerm(*branches[i], [&](const Expression& term, idx_t place) {
      const auto position = candidate_positions.Find(term);
      auto* candidate =
        position ? &candidates[position->second.GetIndex()] : nullptr;
      if (!candidate || candidate->places.size() < branches_seen) {
        uncommon++;
      } else if (candidate->places.size() == branches_seen) {
        candidate->places.push_back(place);
        common++;
      }
    });
    if (common == 0) {
      // nothing found: abort
      return nullptr;
    }
    smallest = std::min(smallest, common + uncommon);
    largest = std::max(largest, common + uncommon);
    branches_seen++;
  }
  std::erase_if(candidates, [&](const CommonTerm& term) {
    return term.places.size() != branches_seen;
  });
  if (largest != candidates.size()) {
    if (smallest == candidates.size()) {
      if (initial_or.IsScored() || initial_or.IsVolatile()) {
        return nullptr;
      }
    } else {
      std::erase_if(candidates, [](const CommonTerm& term) {
        return term.expr.get().IsScored();
      });
    }
  }
  if (candidates.empty()) {
    return nullptr;
  }
  // now for each of the remaining candidates we know that it is contained in
  // all branches of the OR
  auto new_root = std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND);
  for (idx_t i = 0; i < initial_or.GetChildrenMutable().size(); i++) {
    const auto seen = i == first_branch ? 0 : i + (i < first_branch);
    auto terms =
      TakeTerms(initial_or.GetChildrenMutable()[i], candidates, seen);
    if (i == 0) {
      new_root->GetChildrenMutable() = std::move(terms);
    }
  }

  // check if we completely erased one of the children of the OR
  // this happens if we have an OR in the form of "X OR (X AND A)"
  // the left child will be completely empty, as it only contains common
  // expressions in this case, any other children are not useful: X OR (X AND A)
  // is the same as "X" since (1) only tuples that do not qualify "X" will not
  // pass this predicate
  //   and (2) all tuples that qualify "X" will pass this predicate
  for (idx_t i = 0; i < initial_or.GetChildrenMutable().size(); i++) {
    if (!initial_or.GetChildrenMutable()[i]) {
      if (new_root->GetChildrenMutable().size() <= 1) {
        return std::move(new_root->GetChildrenMutable()[0]);
      } else {
        return std::move(new_root);
      }
    }
  }
  // finally we need to add the remaining expressions in the OR to the new root
  if (initial_or.GetChildrenMutable().size() == 1) {
    // one child: skip the OR entirely and only add the single child
    new_root->GetChildrenMutable().push_back(
      std::move(initial_or.GetChildrenMutable()[0]));
  } else if (initial_or.GetChildrenMutable().size() > 1) {
    // multiple children still remain: push them into a new OR and add that to
    // the new root
    auto new_or = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR);
    for (auto& child : initial_or.GetChildrenMutable()) {
      new_or->GetChildrenMutable().push_back(std::move(child));
    }
    new_root->GetChildrenMutable().push_back(std::move(new_or));
  }
  // finally return the new root
  if (new_root->GetChildrenMutable().size() == 1) {
    return std::move(new_root->GetChildrenMutable()[0]);
  }
  return std::move(new_root);
}

}  // namespace duckdb
