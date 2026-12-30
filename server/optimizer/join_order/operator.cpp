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

#include "server/optimizer/join_order/operator.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression_nullability.hpp"

namespace duckdb {

bool JoinOrderConflictDetector::IsCommutative(JoinOrderOperatorType type) {
  return type == JoinOrderOperatorType::INNER ||
         type == JoinOrderOperatorType::CROSS_PRODUCT;
}

static JoinOrderOperatorType AlgebraicType(JoinOrderOperatorType type) {
  // A cross product is an INNER join carrying the degenerate TRUE predicate.
  // Section 6.2 adds an additional applicability check for it, while its
  // algebraic transformation properties remain those of INNER.
  return type == JoinOrderOperatorType::CROSS_PRODUCT
           ? JoinOrderOperatorType::INNER
           : type;
}

static bool ColumnBecomesNull(
  const BoundColumnRefExpression& column, const JoinRelationSet& null_relations,
  const irs::containers::FlatHashMap<TableIndex, RelationIndex>&
    relation_mapping) {
  if (column.Depth() != 0) {
    return false;
  }
  auto entry = relation_mapping.find(column.Binding().table_index);
  return entry != relation_mapping.end() &&
         null_relations.Contains(entry->second);
}

static bool ExpressionRejectsNulls(
  const Expression& expression,
  const std::function<bool(const BoundColumnRefExpression&)>&
    column_becomes_null) {
  if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND ||
      expression.GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
    auto& conjunction = downCast<BoundConjunctionExpression>(expression);
    if (conjunction.GetChildren().empty()) {
      return false;
    }
    auto rejects =
      expression.GetExpressionType() == ExpressionType::CONJUNCTION_OR;
    for (auto& child : conjunction.GetChildren()) {
      if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
        rejects |= ExpressionRejectsNulls(*child, column_becomes_null);
      } else {
        rejects &= ExpressionRejectsNulls(*child, column_becomes_null);
      }
    }
    return rejects;
  }
  if (expression.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL) {
    auto& op = downCast<BoundOperatorExpression>(expression);
    return !op.GetChildren().empty() &&
           ExpressionBecomesNull(*op.GetChildren()[0], column_becomes_null);
  }
  if (BoundComparisonExpression::IsComparison(expression)) {
    if (ComparisonAcceptsNulls(expression.GetExpressionType())) {
      return false;
    }
    auto& comparison = downCast<BoundFunctionExpression>(expression);
    return ExpressionBecomesNull(BoundComparisonExpression::Left(comparison),
                                 column_becomes_null) ||
           ExpressionBecomesNull(BoundComparisonExpression::Right(comparison),
                                 column_becomes_null);
  }
  return expression.GetReturnType().id() == LogicalTypeId::BOOLEAN &&
         ExpressionBecomesNull(expression, column_becomes_null);
}

static bool PredicateRejectsNulls(
  std::span<const JoinCondition> conditions,
  const JoinRelationSet& null_relations,
  const irs::containers::FlatHashMap<TableIndex, RelationIndex>&
    relation_mapping) {
  auto column_becomes_null = [&](const BoundColumnRefExpression& column) {
    return ColumnBecomesNull(column, null_relations, relation_mapping);
  };
  for (auto& condition : conditions) {
    if (condition.IsComparison()) {
      if (ComparisonAcceptsNulls(condition.GetComparisonType())) {
        continue;
      }
      if (ExpressionBecomesNull(condition.GetLHS(), column_becomes_null) ||
          ExpressionBecomesNull(condition.GetRHS(), column_becomes_null)) {
        return true;
      }
    } else if (ExpressionRejectsNulls(condition.GetJoinExpression(),
                                      column_becomes_null)) {
      return true;
    }
  }
  return false;
}

static bool IsAssociative(
  const JoinOrderOperator& left, const JoinOrderOperator& right,
  const JoinRelationSet& shared_relations,
  const irs::containers::FlatHashMap<TableIndex, RelationIndex>&
    relation_mapping) {
  auto left_type = AlgebraicType(left.type);
  auto right_type = AlgebraicType(right.type);
  if (left_type == JoinOrderOperatorType::INNER) {
    return true;
  }
  if (left_type == JoinOrderOperatorType::SEMI &&
      right_type == JoinOrderOperatorType::SEMI) {
    // Table 2, footnote 1: p23 must reject NULLs on the shared input e2.
    return PredicateRejectsNulls(right.conditions, shared_relations,
                                 relation_mapping);
  }
  return false;
}

static bool IsLeftAssociativeCommutative(const JoinOrderOperator& left,
                                         const JoinOrderOperator& right) {
  (void)left;
  (void)right;
  // For INNER, LEFT OUTER, ANTI, and SEMI joins every left
  // associative-commutative entry in Table 3 is true.
  return true;
}

static bool IsRightAssociativeCommutative(const JoinOrderOperator& left,
                                          const JoinOrderOperator& right) {
  return AlgebraicType(left.type) == JoinOrderOperatorType::INNER &&
         AlgebraicType(right.type) == JoinOrderOperatorType::INNER;
}

static void BuildConflictRules(
  JoinOrderOperator& op, JoinRelationSetManager& set_manager,
  const irs::containers::FlatHashMap<TableIndex, RelationIndex>&
    relation_mapping) {
  op.conflict_rules.clear();
  irs::containers::FlatHashSet<
    std::pair<const JoinRelationSet*, const JoinRelationSet*>>
    known;
  const auto add = [&](JoinRelationSet& trigger, JoinRelationSet& input,
                       JoinRelationSet& syntactic_set) {
    auto& intersection = set_manager.Intersection(input, syntactic_set);
    auto& requirement = intersection.Empty() ? input : intersection;
    D_ASSERT(!trigger.Empty());
    D_ASSERT(!requirement.Empty());
    if (known.emplace(&trigger, &requirement).second) {
      op.conflict_rules.emplace_back(trigger, requirement);
    }
  };
  for (auto& child_ref : op.left_operators) {
    auto& child = child_ref.get();
    if (!IsAssociative(child, op, child.right_relations, relation_mapping)) {
      add(child.right_relations, child.left_relations, child.syntactic_set);
    }
    if (!IsLeftAssociativeCommutative(child, op)) {
      add(child.left_relations, child.right_relations, child.syntactic_set);
    }
  }
  for (auto& child_ref : op.right_operators) {
    auto& child = child_ref.get();
    if (!IsAssociative(op, child, child.left_relations, relation_mapping)) {
      add(child.left_relations, child.right_relations, child.syntactic_set);
    }
    if (!IsRightAssociativeCommutative(op, child)) {
      add(child.right_relations, child.left_relations, child.syntactic_set);
    }
  }
}

static void SimplifyConflictRules(JoinOrderOperator& op,
                                  JoinRelationSetManager& set_manager) {
  std::reference_wrapper<JoinRelationSet> total_set = op.syntactic_set;
  bool changed;
  do {
    changed = false;
    for (auto& rule : op.conflict_rules) {
      if (JoinRelationSet::Intersects(total_set, rule.trigger) &&
          !JoinRelationSet::IsSubset(total_set, rule.requirement)) {
        total_set = set_manager.Union(total_set, rule.requirement);
        changed = true;
      }
    }
  } while (changed);
  op.total_set = total_set;

  std::vector<JoinOrderConflictRule> remaining_rules;
  for (auto& rule : op.conflict_rules) {
    if (!JoinRelationSet::IsSubset(op.total_set, rule.requirement)) {
      remaining_rules.push_back(rule);
    }
  }
  op.conflict_rules = std::move(remaining_rules);
  op.left_total_set =
    set_manager.Intersection(op.total_set, op.left_relations);
  op.right_total_set =
    set_manager.Intersection(op.total_set, op.right_relations);
}

void JoinOrderConflictDetector::Build(
  std::span<std::unique_ptr<JoinOrderOperator>> operators,
  JoinRelationSetManager& set_manager,
  const irs::containers::FlatHashMap<TableIndex, RelationIndex>&
    relation_mapping,
  optional_ptr<ClientContext> context) {
  for (auto& op : operators) {
    if (context) {
      context->InterruptCheck();
    }
    D_ASSERT(
      !JoinRelationSet::Intersects(op->left_relations, op->right_relations));
    BuildConflictRules(*op, set_manager, relation_mapping);
    op->must_apply_as_operator =
      op->type != JoinOrderOperatorType::CROSS_PRODUCT &&
      (op->type != JoinOrderOperatorType::INNER || !op->conflict_rules.empty());
    SimplifyConflictRules(*op, set_manager);
#ifdef D_ASSERT_IS_ENABLED
    const auto is_below = [&](const JoinRelationSet& relations) {
      return JoinRelationSet::IsSubsetOfUnion(op->left_relations,
                                              op->right_relations, relations);
    };
    D_ASSERT(is_below(op->total_set));
    for (auto& rule : op->conflict_rules) {
      D_ASSERT(is_below(rule.trigger));
      D_ASSERT(is_below(rule.requirement));
    }
#endif
    if (op->type != JoinOrderOperatorType::CROSS_PRODUCT) {
      D_ASSERT(!op->left_total_set.get().Empty());
      D_ASSERT(!op->right_total_set.get().Empty());
    }
    D_ASSERT(IsApplicable(*op, op->left_relations, op->right_relations));
  }
}

static bool ObeysConflictRules(const JoinOrderOperator& op,
                               const JoinRelationSet& left,
                               const JoinRelationSet& right) {
  for (auto& rule : op.conflict_rules) {
    if ((JoinRelationSet::Intersects(rule.trigger, left) ||
         JoinRelationSet::Intersects(rule.trigger, right)) &&
        !JoinRelationSet::IsSubsetOfUnion(left, right, rule.requirement)) {
      return false;
    }
  }
  return true;
}

bool JoinOrderConflictDetector::IsApplicable(const JoinOrderOperator& op,
                                             const JoinRelationSet& left,
                                             const JoinRelationSet& right) {
  bool direct = JoinRelationSet::IsSubset(left, op.left_total_set) &&
                JoinRelationSet::IsSubset(right, op.right_total_set);
  bool inverted = IsCommutative(op.type) &&
                  JoinRelationSet::IsSubset(left, op.right_total_set) &&
                  JoinRelationSet::IsSubset(right, op.left_total_set);
  if (op.type == JoinOrderOperatorType::CROSS_PRODUCT) {
    // Section 6.2's conservative side condition keeps explicit cross products
    // correct even though their SES is empty.
    direct = direct && JoinRelationSet::Intersects(left, op.left_relations) &&
             JoinRelationSet::Intersects(right, op.right_relations);
    inverted = inverted &&
               JoinRelationSet::Intersects(left, op.right_relations) &&
               JoinRelationSet::Intersects(right, op.left_relations);
  }
  return (direct || inverted) && ObeysConflictRules(op, left, right);
}

bool JoinOrderConflictDetector::MustApplyAsOperator(
  const JoinOrderOperator& op) {
  D_ASSERT(op.type == JoinOrderOperatorType::INNER ||
           op.type == JoinOrderOperatorType::CROSS_PRODUCT ||
           op.must_apply_as_operator);
  D_ASSERT(op.type != JoinOrderOperatorType::CROSS_PRODUCT ||
           !op.must_apply_as_operator);
  D_ASSERT(op.type == JoinOrderOperatorType::CROSS_PRODUCT ||
           op.must_apply_as_operator ||
           (op.conflict_rules.empty() &&
            op.total_set.get().count == op.syntactic_set.get().count));
  return op.must_apply_as_operator;
}

bool JoinOrderConflictDetector::IsCompletedBy(
  const JoinOrderOperator& op, const JoinRelationSet& relations) {
  if (op.type == JoinOrderOperatorType::CROSS_PRODUCT) {
    return JoinRelationSet::Intersects(relations, op.left_relations) &&
           JoinRelationSet::Intersects(relations, op.right_relations);
  }
  return JoinRelationSet::IsSubset(relations, op.left_total_set) &&
         JoinRelationSet::IsSubset(relations, op.right_total_set);
}

}  // namespace duckdb
