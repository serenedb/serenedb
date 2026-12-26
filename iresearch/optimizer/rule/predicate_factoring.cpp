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

#include "iresearch/optimizer/rule/predicate_factoring.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/parser/expression_map.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PredicateFactoringRule::PredicateFactoringRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // Match on a ConjunctionExpression that has at least one
  // ConjunctionExpression as a child
  auto op = std::make_unique<ConjunctionExpressionMatcher>();
  op->matchers.push_back(std::make_unique<ConjunctionExpressionMatcher>());
  op->policy = SetMatcher::Policy::SOME;
  root = std::move(op);
}

static bool ExpressionIsDisjunction(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
         expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR;
}

static void ExtractDisjunctedPredicates(
  Expression& expression,
  std::vector<std::reference_wrapper<Expression>>& disjuncted_children) {
  if (ExpressionIsDisjunction(expression)) {
    auto& disjunction = downCast<BoundConjunctionExpression>(expression);
    for (auto& child : disjunction.GetChildren()) {
      ExtractDisjunctedPredicates(*child, disjuncted_children);
    }
  } else {
    disjuncted_children.push_back(expression);
  }
}

static bool ColumnBindingIsvalid(const ColumnBinding& column_binding) {
  return column_binding.table_index.IsValid() &&
         column_binding.column_index.IsValid();
}

static bool GetSingleColumnBinding(const Expression& expr,
                                   ColumnBinding& column_binding) {
  if (expr.IsVolatile()) {
    return false;
  }

  column_binding = ColumnBinding();

  bool found_multiple = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expr, [&](const BoundColumnRefExpression& colref) {
      if (!ColumnBindingIsvalid(column_binding)) {
        column_binding = colref.Binding();
      } else if (column_binding != colref.Binding()) {
        found_multiple = true;
      }
    });

  return ColumnBindingIsvalid(column_binding) && !found_multiple;
}

static void ExtractDisjunctedPredicates(
  Expression& expression,
  column_binding_map_t<std::vector<std::reference_wrapper<Expression>>>&
    binding_map);

static void ExtractConjunctedPredicates(
  BoundConjunctionExpression& conjunction,
  column_binding_map_t<std::vector<std::reference_wrapper<Expression>>>&
    binding_map) {
  D_ASSERT(conjunction.GetExpressionType() == ExpressionType::CONJUNCTION_AND);
  for (auto& conjunction_child : conjunction.GetChildren()) {
    if (conjunction_child->GetExpressionClass() ==
          ExpressionClass::BOUND_CONJUNCTION &&
        conjunction_child->GetExpressionType() ==
          ExpressionType::CONJUNCTION_AND) {
      ExtractConjunctedPredicates(
        downCast<BoundConjunctionExpression>(*conjunction_child), binding_map);
    } else {
      ExtractDisjunctedPredicates(*conjunction_child, binding_map);
    }
  }
}

static void ExtractDisjunctedPredicates(
  Expression& expression,
  column_binding_map_t<std::vector<std::reference_wrapper<Expression>>>&
    binding_map) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
      expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    ExtractConjunctedPredicates(
      downCast<BoundConjunctionExpression>(expression), binding_map);
  } else {
    ColumnBinding single_binding;
    if (!expression.CanThrow() &&
        GetSingleColumnBinding(expression, single_binding)) {
      binding_map[single_binding].push_back(expression);
    }
  }
}

static column_binding_map_t<std::vector<std::reference_wrapper<Expression>>>
GetDisjunctedPredicateMap(Expression& expression) {
  std::vector<std::reference_wrapper<Expression>> disjuncted_children;
  ExtractDisjunctedPredicates(expression, disjuncted_children);
  D_ASSERT(disjuncted_children.size() > 1);

  // Extract predicates of the first child
  auto& first_child = disjuncted_children[0].get();
  D_ASSERT(!ExpressionIsDisjunction(first_child));
  column_binding_map_t<std::vector<std::reference_wrapper<Expression>>>
    remaining_binding_map;
  ExtractDisjunctedPredicates(first_child, remaining_binding_map);
  column_binding_map_t<expression_set_t> seen_predicates;
  for (auto& entry : remaining_binding_map) {
    auto& seen = seen_predicates[entry.first];
    for (auto& predicate : entry.second) {
      seen.insert(predicate.get());
    }
  }

  for (idx_t child_idx = 1; child_idx < disjuncted_children.size();
       child_idx++) {
    auto& child = disjuncted_children[child_idx].get();
    D_ASSERT(!ExpressionIsDisjunction(child));
    column_binding_map_t<std::vector<std::reference_wrapper<Expression>>>
      child_binding_map;
    ExtractDisjunctedPredicates(child, child_binding_map);

    // Bindings must appear in both maps to be considered for predicate
    // factoring
    erase_if(remaining_binding_map, [&](auto& entry) {
      auto child_it = child_binding_map.find(entry.first);
      if (child_it == child_binding_map.end()) {
        return true;
      }
      auto& seen = seen_predicates[entry.first];
      for (auto& new_predicate : child_it->second) {
        if (seen.insert(new_predicate.get()).second) {
          entry.second.push_back(new_predicate.get());
        }
      }
      return false;
    });
  }

  return remaining_binding_map;
}

std::unique_ptr<Expression> PredicateFactoringRule::Apply(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) {
  // Only applies to top-level FILTER expressions
  if ((op.type != LogicalOperatorType::LOGICAL_FILTER &&
       op.type != LogicalOperatorType::LOGICAL_ANY_JOIN) ||
      !is_root || !rewriter.DerivesFilters()) {
    return nullptr;
  }

  // The expression must be an OR TODO: could also implement some common
  // expression extraction for AND
  if (!ExpressionIsDisjunction(bindings[0])) {
    return nullptr;
  }

  ColumnBinding column_binding;
  if (GetSingleColumnBinding(bindings[0], column_binding)) {
    return nullptr;  // If it only applies to one column binding it can be
                     // pushed down already
  }

  // Extract map from single column binding to expression it is contained in
  const auto binding_map = GetDisjunctedPredicateMap(bindings[0].get());
  if (binding_map.empty()) {
    return nullptr;  // None qualify
  }

  // binding_map is a hash map whose iteration order depends on memory layout,
  // so iterating it directly makes the derived filter -- and therefore the
  // EXPLAIN plan -- vary between builds. Visit the bindings in a deterministic
  // (table_index, column_index) order instead.
  std::vector<ColumnBinding> sorted_bindings;
  sorted_bindings.reserve(binding_map.size());
  for (auto& entry : binding_map) {
    sorted_bindings.push_back(entry.first);
  }
  absl::c_sort(sorted_bindings,
               [](const ColumnBinding& lhs, const ColumnBinding& rhs) {
                 return lhs.table_index != rhs.table_index
                          ? lhs.table_index < rhs.table_index
                          : lhs.column_index < rhs.column_index;
               });

  auto derived_filter = std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND);
  for (auto binding_it = sorted_bindings.rbegin();
       binding_it != sorted_bindings.rend(); ++binding_it) {
    auto& predicates = binding_map.find(*binding_it)->second;
    D_ASSERT(!predicates.empty());
    if (absl::c_any_of(predicates,
                       [](const std::reference_wrapper<Expression>& predicate) {
                         return predicate.get().IsScored();
                       })) {
      continue;
    }

    // Create disjunction on single-column predicates
    if (predicates.size() == 1) {
      auto column_filter = predicates[0].get().Copy();
      column_filter->SetRewriteGuard(RewriteGuard::DERIVED);
      derived_filter->GetChildrenMutable().push_back(std::move(column_filter));
      continue;
    }
    auto column_filter = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR);
    column_filter->SetRewriteGuard(RewriteGuard::DERIVED);
    column_filter->GetChildrenMutable().reserve(predicates.size());
    for (auto& expr : predicates) {
      column_filter->GetChildrenMutable().push_back(expr.get().Copy());
    }
    derived_filter->GetChildrenMutable().push_back(std::move(column_filter));
  }
  if (derived_filter->GetChildren().empty()) {
    return nullptr;
  }

  // Now add the derived filter as an AND to the original expression
  auto result = std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND);
  result->GetChildrenMutable().push_back(bindings[0].get().Copy());
  if (derived_filter->GetChildren().size() == 1) {
    result->GetChildrenMutable().push_back(
      std::move(derived_filter->GetChildrenMutable()[0]));
  } else {
    result->GetChildrenMutable().push_back(std::move(derived_filter));
  }
  return std::move(result);
}

}  // namespace duckdb
