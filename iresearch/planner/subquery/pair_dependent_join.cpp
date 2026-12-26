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

#include <absl/strings/str_cat.h>

#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_subquery_expression.hpp"
#include "iresearch/planner/expression_binder/lateral_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/joinside.hpp"
#include "iresearch/planner/operator/logical_any_join.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/planner/subquery/column_binding_layout.hpp"
#include "iresearch/planner/subquery/pair_dependent_full_outer_join.hpp"
#include "iresearch/planner/subquery/recursive_dependent_join_planner.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator>
RecursiveDependentJoinPlanner::PlanPairDependentLateralJoin(
  Binder& binder, std::unique_ptr<LogicalOperator> left,
  std::unique_ptr<LogicalOperator> right, std::unique_ptr<Expression> condition,
  const irs::containers::NodeHashSet<TableIndex>& left_bindings,
  JoinType join_type) {
  auto filter = std::make_unique<LogicalFilter>(std::move(condition));
  filter->AddChild(std::move(right));
  right = std::move(filter);
  auto correlated_columns =
    LateralBinder::InsertLateralScope(*right, left_bindings);
  if (correlated_columns.empty()) {
    throw InternalException(
      "Pair-dependent join condition did not produce lateral correlations");
  }
  return binder.PlanLateralJoin(std::move(left), std::move(right),
                                correlated_columns, join_type, nullptr);
}

static bool HasPairDependentSubquery(
  Expression& expression,
  const irs::containers::NodeHashSet<TableIndex>& left_bindings,
  const irs::containers::NodeHashSet<TableIndex>& right_bindings) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY &&
      JoinSide::GetCurrentJoinSide(expression, left_bindings, right_bindings) ==
        JoinSide::BOTH) {
    return true;
  }
  bool result = false;
  ExpressionIterator::EnumerateChildren(expression, [&](Expression& child) {
    result =
      result || HasPairDependentSubquery(child, left_bindings, right_bindings);
  });
  return result;
}

static bool SupportsPairDependentRewrite(JoinType join_type) {
  switch (join_type) {
    case JoinType::LEFT:
    case JoinType::RIGHT:
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
    case JoinType::OUTER:
      return true;
    default:
      return false;
  }
}

bool RecursiveDependentJoinPlanner::CanRewritePairDependentJoinCondition(
  LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_ANY_JOIN ||
      op.children.size() != 2) {
    return false;
  }
  auto& join = downCast<LogicalAnyJoin>(op);
  if (!join.condition || !SupportsPairDependentRewrite(join.join_type)) {
    return false;
  }
  irs::containers::NodeHashSet<TableIndex> left_bindings;
  irs::containers::NodeHashSet<TableIndex> right_bindings;
  LogicalJoin::GetTableReferences(*op.children[0], left_bindings);
  LogicalJoin::GetTableReferences(*op.children[1], right_bindings);
  return HasPairDependentSubquery(*join.condition, left_bindings,
                                  right_bindings);
}

static std::unique_ptr<LogicalOperator> RestoreJoinOutput(
  Binder& binder, std::unique_ptr<LogicalOperator> plan,
  const std::vector<ColumnBinding>& expected_bindings,
  const BindingReplacementGraph& input_replacements,
  BindingReplacementGraph& replacements) {
  plan->ResolveOperatorTypes();
  auto output = ColumnBindingLayout(plan->GetColumnBindings(),
                                    "normalized pair-dependent join output");
  if (output.HasSameLayout(expected_bindings)) {
    return plan;
  }
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(expected_bindings.size());
  for (auto& binding : expected_bindings) {
    auto position = output.GetPosition(input_replacements.Resolve(binding));
    expressions.push_back(std::make_unique<BoundColumnRefExpression>(
      plan->types[position], input_replacements.Resolve(binding)));
  }
  auto projection = std::make_unique<LogicalProjection>(
    binder.GenerateTableIndex(), std::move(expressions));
  projection->children.push_back(std::move(plan));
  auto projection_bindings = projection->GetColumnBindings();
  for (idx_t i = 0; i < expected_bindings.size(); i++) {
    replacements.Add(expected_bindings[i], projection_bindings[i]);
  }
  return std::move(projection);
}

static std::unique_ptr<LogicalMaterializedCTE> MoveToCTE(
  Binder& binder, std::unique_ptr<LogicalOperator>& input,
  BindingReplacementGraph& replacements) {
  const auto bindings = input->GetColumnBindings();
  input = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(),
                                            std::move(input));
  input->ResolveOperatorTypes();
  std::vector<Identifier> names;
  names.reserve(bindings.size());
  for (idx_t i = 0; i < bindings.size(); i++) {
    names.emplace_back(absl::StrCat("__join_input_", i));
  }
  const auto cte_index = binder.GenerateTableIndex();
  auto reader = std::make_unique<LogicalCTERef>(
    binder.GenerateTableIndex(), cte_index, input->types, std::move(names));
  const auto reader_bindings = reader->GetColumnBindings();
  for (idx_t i = 0; i < bindings.size(); i++) {
    replacements.Add(bindings[i], reader_bindings[i]);
  }
  auto cte = std::make_unique<LogicalMaterializedCTE>(
    Identifier(absl::StrCat("__join_input_", cte_index.index)), cte_index,
    bindings.size(), std::move(input), nullptr,
    CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
  input = std::move(reader);
  return cte;
}

bool RecursiveDependentJoinPlanner::TryRewritePairDependentJoinCondition(
  Binder& binder, std::unique_ptr<LogicalOperator>& op,
  BindingReplacementGraph& replacements) {
  if (!op || !CanRewritePairDependentJoinCondition(*op)) {
    return false;
  }

  auto& join = downCast<LogicalAnyJoin>(*op);
  auto join_type = join.join_type;
  auto expected_bindings = op->GetColumnBindings();
  irs::containers::NodeHashSet<TableIndex> left_bindings;
  irs::containers::NodeHashSet<TableIndex> right_bindings;
  LogicalJoin::GetTableReferences(*op->children[0], left_bindings);
  LogicalJoin::GetTableReferences(*op->children[1], right_bindings);
  if (join_type == JoinType::OUTER) {
    op->children[0]->ResolveOperatorTypes();
    op->children[1]->ResolveOperatorTypes();
    if (op->children[0]->GetColumnBindings().empty() ||
        op->children[1]->GetColumnBindings().empty()) {
      return false;
    }
  }

  auto condition = std::move(join.condition);
  auto left = std::move(op->children[0]);
  auto right = std::move(op->children[1]);

  if (join_type == JoinType::OUTER) {
    auto result = PairDependentFullOuterJoinPlanner::Plan(
      binder, std::move(condition), std::move(left), std::move(right),
      left_bindings, right_bindings);
    op = std::move(result.plan);
    replacements = std::move(result.output_replacements);
    return true;
  }
  if (PropagatesBuildSide(join_type)) {
    std::swap(left, right);
    std::swap(left_bindings, right_bindings);
    join_type = InverseJoinType(join_type);
  }
  std::unique_ptr<LogicalMaterializedCTE> cte;
  BindingReplacementGraph input_replacements;
  if (right->HasVolatileExpressions()) {
    cte = MoveToCTE(binder, right, input_replacements);
    CorrelatedColumnBindingReplacer replacer;
    input_replacements.AddTo(replacer);
    replacer.VisitExpression(&condition);
  }
  op = PlanPairDependentLateralJoin(binder, std::move(left), std::move(right),
                                    std::move(condition), left_bindings,
                                    join_type);
  op = RestoreJoinOutput(binder, std::move(op), expected_bindings,
                         input_replacements, replacements);
  if (cte) {
    cte->children[1] = std::move(op);
    op = std::move(cte);
  }
  return true;
}

}  // namespace duckdb
