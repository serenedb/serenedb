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

#include "iresearch/optimizer/rule/distributivity.hpp"

#include <algorithm>

#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/optimizer/matcher/expression_matcher.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"

namespace duckdb {

namespace {

struct CommonTerm {
  std::reference_wrapper<const Expression> expr;
  idx_t branches;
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
    callback(branch);
    return;
  }
  for (auto& term : branch.Cast<BoundConjunctionExpression>().GetChildren()) {
    callback(*term);
  }
}

}  // namespace

DistributivityRule::DistributivityRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // we match on an OR expression within a LogicalFilter node
  root = std::make_unique<ExpressionMatcher>();
  root->expr_type = std::make_unique<SpecificExpressionTypeMatcher>(
    ExpressionType::CONJUNCTION_OR);
}

std::unique_ptr<Expression> DistributivityRule::ExtractExpression(
  BoundConjunctionExpression& conj, idx_t idx, const Expression& expr) {
  auto& child = conj.GetChildrenMutable()[idx];
  std::unique_ptr<Expression> result;
  if (child->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    // AND, remove expression from the list
    auto& and_expr = child->Cast<BoundConjunctionExpression>();
    for (idx_t i = 0; i < and_expr.GetChildrenMutable().size(); i++) {
      if (and_expr.GetChildrenMutable()[i]->Equals(expr)) {
        result = std::move(and_expr.GetChildrenMutable()[i]);
        and_expr.GetChildrenMutable().erase(
          and_expr.GetChildrenMutable().begin() + i);
        break;
      }
    }
    if (and_expr.GetChildrenMutable().size() == 1) {
      conj.GetChildrenMutable()[idx] =
        std::move(and_expr.GetChildrenMutable()[0]);
    }
  }
  // not an AND node(e.g. (X AND B) OR X) or this is the last expr,
  // remove the entire expression
  if (!result) {
    D_ASSERT(child->Equals(expr));
    result = std::move(child);
    conj.GetChildrenMutable()[idx] = nullptr;
  }
  D_ASSERT(result);
  return result;
}

std::unique_ptr<Expression> DistributivityRule::Apply(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) {
  auto& initial_or = bindings[0].get().Cast<BoundConjunctionExpression>();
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
  ForEachTerm(*branches[first_branch], [&](const Expression& term) {
    if (!merge_volatile && term.IsVolatile()) {
      left_out++;
      return;
    }
    auto& position = candidate_positions[term];
    if (!position.IsValid()) {
      position = candidates.size();
      candidates.emplace_back(term, 1);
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
    ForEachTerm(*branches[i], [&](const Expression& term) {
      const auto position = candidate_positions.Find(term);
      auto* candidate =
        position ? &candidates[position->second.GetIndex()] : nullptr;
      if (!candidate || candidate->branches < branches_seen) {
        uncommon++;
      } else if (candidate->branches == branches_seen) {
        candidate->branches++;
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
    return term.branches != branches_seen;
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
  for (auto& candidate : candidates) {
    D_ASSERT(initial_or.GetChildrenMutable().size() > 0);

    // extract the expression from the first child of the OR
    auto result = ExtractExpression(initial_or, 0, candidate.expr);
    // now for the subsequent expressions, simply remove the expression
    for (idx_t i = 1; i < initial_or.GetChildrenMutable().size(); i++) {
      ExtractExpression(initial_or, i, *result);
    }
    // now we add the expression to the new root
    new_root->GetChildrenMutable().push_back(std::move(result));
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
