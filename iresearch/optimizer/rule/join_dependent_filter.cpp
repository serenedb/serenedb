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

#include "iresearch/optimizer/rule/join_dependent_filter.hpp"

#include "iresearch/optimizer/expression_rewriter.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

JoinDependentFilterRule::JoinDependentFilterRule(ExpressionRewriter& rewriter)
  : Rule(rewriter) {
  // Match on a ConjunctionExpression that has at least two
  // ConjunctionExpressions as children
  auto op = std::make_unique<ConjunctionExpressionMatcher>();
  op->matchers.push_back(std::make_unique<ConjunctionExpressionMatcher>());
  op->policy = SetMatcher::Policy::SOME;
  root = std::move(op);
}

static void GetTableIndices(
  const Expression& root_expr,
  irs::containers::NodeHashSet<TableIndex>& table_idxs) {
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    root_expr, [&](const BoundColumnRefExpression& colref) {
      table_idxs.insert(colref.Binding().table_index);
    });
}

static inline bool ExpressionReferencesMultipleTables(
  const Expression& binding) {
  irs::containers::NodeHashSet<TableIndex> table_idxs;
  GetTableIndices(binding, table_idxs);
  return table_idxs.size() > 1;
}

static inline void ExtractConjunctedExpressions(
  Expression& expression,
  irs::containers::NodeHashMap<
    TableIndex, std::vector<std::unique_ptr<Expression>>>& expressions) {
  if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    auto& conjunction = downCast<BoundConjunctionExpression>(expression);
    for (auto& child : conjunction.GetChildren()) {
      ExtractConjunctedExpressions(*child, expressions);
    }
  } else if (!expression.IsVolatile() && !expression.CanThrow()) {
    irs::containers::NodeHashSet<TableIndex> table_idxs;
    GetTableIndices(expression, table_idxs);
    if (table_idxs.size() != 1) {
      return;  // Needs to reference exactly one table
    }

    expressions[*table_idxs.begin()].push_back(expression.Copy());
  }
}

std::unique_ptr<Expression> JoinDependentFilterRule::Apply(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<Expression>>& bindings, bool& changes_made,
  bool is_root) {
  // Only applies to top-level expressions
  if (!is_root || !rewriter.DerivesFilters()) {
    return nullptr;
  }

  // Only applies to these operators
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_FILTER:
      break;
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN: {
      // Only applies to these join types
      const auto& join = downCast<LogicalJoin>(op);
      switch (join.join_type) {
        case JoinType::INNER:
        case JoinType::SEMI:
          break;
        default:
          return nullptr;
      }
      break;
    }
    default:
      return nullptr;
  }

  // The expression must be an OR
  auto& conjunction = downCast<BoundConjunctionExpression>(bindings[0].get());
  if (conjunction.GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
    return nullptr;
  }

  // Must have at least one join-dependent AND expression
  const auto& children = conjunction.GetChildren();
  bool eligible = false;
  for (const auto& child : children) {
    if (child->GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION &&
        child->GetExpressionType() == ExpressionType::CONJUNCTION_AND &&
        ExpressionReferencesMultipleTables(*child)) {
      eligible = true;
      break;
    }
  }
  if (!eligible) {
    return nullptr;
  }

  // Extract all comparison expressions between column references and constants
  // that are AND'ed together
  auto conjuncted_expressions = std::make_unique<irs::containers::NodeHashMap<
    TableIndex, std::vector<std::unique_ptr<Expression>>>[]>(children.size());
  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    ExtractConjunctedExpressions(*children[child_idx],
                                 conjuncted_expressions[child_idx]);
  }

  auto derived_filter = std::make_unique<BoundConjunctionExpression>(
    ExpressionType::CONJUNCTION_AND);
  for (auto& entry : conjuncted_expressions[0]) {
    auto derived_entry_filter = std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_OR);
    derived_entry_filter->SetRewriteGuard(RewriteGuard::DERIVED);
    derived_entry_filter->GetChildrenMutable().push_back(
      BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                         std::move(entry.second)));

    bool found = true;
    for (idx_t conj_idx = 1; conj_idx < children.size(); conj_idx++) {
      auto& other_entry = conjuncted_expressions[conj_idx];
      auto other_it = other_entry.find(entry.first);
      if (other_it == other_entry.end()) {
        found = false;
        break;  // Expression does not appear in every conjuncted expression,
                // cannot derive any restriction
      }
      derived_entry_filter->GetChildrenMutable().push_back(
        BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND,
                                           std::move(other_it->second)));
    }

    if (!found) {
      continue;  // Expression must show up in every entry
    }

    derived_filter->GetChildrenMutable().push_back(
      std::move(derived_entry_filter));
  }

  if (derived_filter->GetChildrenMutable().empty()) {
    return nullptr;  // Could not derive filters that can be pushed down
  }

  // Add the derived expression to the original expression with an AND
  std::unique_ptr<Expression> result =
    std::make_unique<BoundConjunctionExpression>(
      ExpressionType::CONJUNCTION_AND);
  auto& result_conjunction = downCast<BoundConjunctionExpression>(*result);
  result_conjunction.GetChildrenMutable().push_back(conjunction.Copy());

  if (derived_filter->GetChildrenMutable().size() == 1) {
    result_conjunction.GetChildrenMutable().push_back(
      std::move(derived_filter->GetChildrenMutable()[0]));
  } else {
    result_conjunction.GetChildrenMutable().push_back(
      std::move(derived_filter));
  }
  return result;
}

}  // namespace duckdb
