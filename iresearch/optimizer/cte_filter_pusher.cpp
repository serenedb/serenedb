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

#include "iresearch/optimizer/cte_filter_pusher.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/optimizer/cte_join_filter_pusher.hpp"
#include "iresearch/optimizer/filter_pushdown.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/expression_barrier.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/logical_cteref.hpp"
#include "iresearch/planner/operator/logical_filter.hpp"
#include "iresearch/planner/operator/logical_materialized_cte.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

CTEFilterPusher::CTEFilterPusher(Optimizer& optimizer_p)
  : optimizer(optimizer_p) {}

static bool HasMaterializedCTE(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
         absl::c_any_of(op.children,
                        [](const std::unique_ptr<LogicalOperator>& child) {
                          return HasMaterializedCTE(*child);
                        });
}

std::unique_ptr<LogicalOperator> CTEFilterPusher::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  if (!HasMaterializedCTE(*op)) {
    return op;
  }
  // Scalar producer pushdown must preserve markers referenced by CTE consumers.
  FilterPushdown pushdown(optimizer);
  irs::containers::FlatHashSet<TableIndex> referenced_bindings;
  pushdown.CheckMarkToSemi(*op, referenced_bindings);

  Visit(op, nullptr);

  CTEJoinFilterPusher join_pusher(optimizer);
  join_pusher.Optimize(*op);
  return op;
}

void CTEFilterPusher::ClearDependencies(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    downCast<LogicalMaterializedCTE>(op).filter_dependency.reset();
  }
  for (auto& child : op.children) {
    ClearDependencies(*child);
  }
}

static bool CallsWritingFunction(const Expression& expr) {
  return (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
          downCast<BoundFunctionExpression>(expr)
            .Function()
            .RequiresOrderedExecution()) ||
         ExpressionIterator::AnyChild(expr, CallsWritingFunction);
}

static bool Writes(const LogicalOperator& op) {
  bool writes = op.HasOwnSideEffects();
  LogicalOperatorVisitor::EnumerateExpressions(
    op, [&](const std::unique_ptr<Expression>* expr) {
      writes = writes || CallsWritingFunction(**expr);
    });
  return writes ||
         absl::c_any_of(op.children,
                        [](const std::unique_ptr<LogicalOperator>& child) {
                          return Writes(*child);
                        });
}

void CTEFilterPusher::Visit(
  std::unique_ptr<LogicalOperator>& op,
  optional_ptr<std::unique_ptr<LogicalOperator>> filter) {
  StackDepth::Check();
  if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
    auto& cte = downCast<LogicalMaterializedCTE>(*op);
    cte_consumers.try_emplace(cte.table_index);
    Visit(cte.children[1], nullptr);
    auto consumers = std::move(cte_consumers.extract(cte.table_index).mapped());
    Restrict(cte, consumers);
    Visit(cte.children[0], nullptr);
    return;
  }
  if (op->type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& ref = downCast<LogicalCTERef>(*op);
    if (auto entry = cte_consumers.find(ref.cte_index);
        entry != cte_consumers.end()) {
      entry->second.push_back(Consumer{ref, filter, recursive_steps > 0});
    }
    return;
  }
  for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
    const bool recursive_step =
      op->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE && child_idx == 1;
    recursive_steps += recursive_step;
    if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
      Visit(op->children[child_idx], op);
    } else {
      Visit(op->children[child_idx], nullptr);
    }
    recursive_steps -= recursive_step;
  }
}

static ColumnBindingReplacer ReplaceByPosition(
  LogicalOperator& cte_ref, const std::vector<ColumnBinding>& cte_bindings) {
  const auto ref_bindings = cte_ref.GetColumnBindings();
  D_ASSERT(ref_bindings.size() == cte_bindings.size());
  ColumnBindingReplacer replacer;
  replacer.replacement_bindings.reserve(ref_bindings.size());
  for (idx_t i = 0; i < ref_bindings.size(); i++) {
    replacer.replacement_bindings.emplace_back(ref_bindings[i],
                                               cte_bindings[i]);
  }
  return replacer;
}

static std::unique_ptr<Expression> Combine(
  ExpressionType type, std::vector<std::unique_ptr<Expression>> expressions) {
  if (expressions.size() == 1) {
    return std::move(expressions[0]);
  }
  auto result = std::make_unique<BoundConjunctionExpression>(type);
  result->GetChildrenMutable() = std::move(expressions);
  return result;
}

static bool IsRepeatable(const std::unique_ptr<Expression>& expr) {
  return !expr->IsVolatile() && !ExpressionBarrier::Contains(*expr);
}

static std::unique_ptr<Expression> KeepFailingRows(
  std::unique_ptr<Expression> filter) {
  auto attempt = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_TRY, LogicalType::BOOLEAN);
  attempt->GetChildrenMutable().push_back(BoundComparisonExpression::Create(
    ExpressionType::COMPARE_NOT_DISTINCT_FROM, std::move(filter),
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true))));
  return BoundComparisonExpression::Create(
    ExpressionType::COMPARE_DISTINCT_FROM, std::move(attempt),
    std::make_unique<BoundConstantExpression>(Value::BOOLEAN(false)));
}

static std::unique_ptr<Expression> CopyConjuncts(
  const LogicalOperator& filter, ColumnBindingReplacer& replacer,
  bool can_expose_errors) {
  std::vector<std::unique_ptr<Expression>> conjuncts;
  for (auto& expr : filter.expressions) {
    if (!IsRepeatable(expr)) {
      continue;
    }
    auto conjunct = expr->Copy();
    replacer.VisitExpression(&conjunct);
    if (can_expose_errors && conjunct->CanThrow()) {
      conjunct = KeepFailingRows(std::move(conjunct));
    }
    conjuncts.push_back(std::move(conjunct));
  }
  return conjuncts.empty()
           ? nullptr
           : Combine(ExpressionType::CONJUNCTION_AND, std::move(conjuncts));
}

void CTEFilterPusher::Restrict(LogicalMaterializedCTE& cte,
                               std::vector<Consumer>& consumers) {
  optional_ptr<const Consumer> filtered;
  idx_t filter_count = 0;
  std::vector<std::reference_wrapper<LogicalCTERef>> references;
  for (auto& consumer : consumers) {
    references.push_back(consumer.ref);
    if (consumer.filter) {
      filtered = consumer;
      filter_count++;
    }
  }
  const auto unfiltered_read_the_same_rows = [&] {
    return filter_count == 1 && cte.filter_dependency &&
           cte.filter_dependency->MatchesConsumers(references) &&
           filtered->ref.get().table_index == cte.filter_dependency->row_scan;
  };
  if (filter_count == 0 ||
      (filter_count != consumers.size() && !unfiltered_read_the_same_rows()) ||
      Writes(*cte.children[0])) {
    return;
  }

  // Dropping a conjunct must not expose errors it previously short-circuited.
  const bool can_expose_errors =
    absl::c_any_of(consumers, [](const Consumer& consumer) {
      return consumer.filter &&
             (consumer.can_be_skipped ||
              !absl::c_all_of((*consumer.filter)->expressions, IsRepeatable));
    });
  const auto cte_bindings = cte.children[0]->GetColumnBindings();
  std::vector<std::unique_ptr<Expression>> alternatives;
  for (auto& consumer : consumers) {
    if (!consumer.filter) {
      continue;
    }
    auto replacer = ReplaceByPosition(consumer.ref.get(), cte_bindings);
    auto conjuncts =
      CopyConjuncts(**consumer.filter, replacer, can_expose_errors);
    if (!conjuncts) {
      return;
    }
    alternatives.push_back(std::move(conjuncts));
  }
  auto cte_filter = std::make_unique<LogicalFilter>(
    Combine(ExpressionType::CONJUNCTION_OR, std::move(alternatives)));
  optimizer.rewriter.VisitOperator(*cte_filter);
  LogicalFilter::SplitPredicates(cte_filter->expressions);
  RemoveEnforcedConjuncts(*cte_filter, cte_bindings, consumers);
  cte_filter->children.push_back(std::move(cte.children[0]));

  FilterPushdown pushdown(
    optimizer,
    {.projection_mode =
       FilterPushdown::ProjectionMode::PRESERVE_COMPUTED_EXPRESSIONS});
  cte.children[0] = pushdown.Rewrite(std::move(cte_filter));
}

//! Expressions that compare equal can still differ in a constant like -0.0,
//! which a function can tell from 0.0
static bool EqualMeansIdentical(const Expression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    return !TypeVisitor::EqualValuesCanDiffer(expr.GetReturnType());
  }
  bool result = expr.GetExpressionClass() != ExpressionClass::BOUND_LAMBDA;
  ExpressionIterator::EnumerateChildren(expr, [&](const Expression& child) {
    result &= EqualMeansIdentical(child);
  });
  return result;
}

static bool CanDropIfEnforced(const Expression& expr) {
  return !expr.IsVolatile() && !expr.CanThrow() && !expr.HasParameter() &&
         !ExpressionBarrier::Contains(expr) && EqualMeansIdentical(expr);
}

void CTEFilterPusher::RemoveEnforcedConjuncts(
  const LogicalFilter& cte_filter,
  const std::vector<ColumnBinding>& cte_bindings,
  std::vector<Consumer>& consumers) {
  for (auto& consumer : consumers) {
    if (!consumer.filter) {
      continue;
    }
    auto& filter = *consumer.filter;
    auto replacer = ReplaceByPosition(consumer.ref.get(), cte_bindings);
    std::erase_if(
      filter->expressions, [&](const std::unique_ptr<Expression>& expr) {
        if (!CanDropIfEnforced(*expr)) {
          return false;
        }
        auto conjunct = expr->Copy();
        replacer.VisitExpression(&conjunct);
        return absl::c_any_of(cte_filter.expressions,
                              [&](const std::unique_ptr<Expression>& enforced) {
                                return CanDropIfEnforced(*enforced) &&
                                       enforced->Equals(*conjunct);
                              });
      });
    if (filter->expressions.empty() && !filter->HasProjectionMap()) {
      filter = std::move(filter->children[0]);
    }
  }
}

}  // namespace duckdb
