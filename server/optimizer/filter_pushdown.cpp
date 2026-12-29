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

#include "server/optimizer/filter_pushdown.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/optimizer/filter_pushdown/combiner.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/join.hpp"
#include "server/planner/operator/unnest.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/operator/window.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

namespace {

void KeepSearchPredicatesForSQL(LogicalOperator& op) {
  StackDepth::Check();
  if (op.type == LogicalOperatorType::LOGICAL_GET) {
    auto& get = downCast<LogicalGet>(op);
    if (sdb::connector::IsSereneDBScan(get)) {
      get.function.pushdown_complex_filter = nullptr;
      get.function.pushdown_remaining_filter = nullptr;
    }
  }
  for (auto& child : op.children) {
    KeepSearchPredicatesForSQL(*child);
  }
}

}  // namespace

static bool ExpressionsBecomeFilters(const LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
    return true;
  }
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      return downCast<LogicalJoin>(op).join_type == JoinType::INNER;
    default:
      return false;
  }
}

void FilterPushdown::CheckMarkToSemi(
  LogicalOperator& op,
  irs::containers::FlatHashSet<TableIndex>& referenced_bindings) {
  std::vector<TableIndex> added_bindings;
  if (!ExpressionsBecomeFilters(op)) {
    LogicalOperatorVisitor::EnumerateExpressions(
      static_cast<const LogicalOperator&>(op),
      [&](const std::unique_ptr<Expression>* expression) {
        ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
          **expression, [&](const BoundColumnRefExpression& column_ref) {
            if (referenced_bindings.insert(column_ref.Binding().table_index)
                  .second) {
              added_bindings.push_back(column_ref.Binding().table_index);
            }
          });
      });
  }

  switch (op.type) {
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(op);
      if (join.join_type != JoinType::MARK) {
        break;
      }
      // if an operator above the mark join includes the mark join index,
      // then the mark join cannot be converted to a semi join
      if (referenced_bindings.find(join.mark_index) !=
          referenced_bindings.end()) {
        join.convert_mark_to_semi = false;
      }
      break;
    }
    default:
      break;
  }

  // Recurse into each child with the bindings referenced on this path.
  for (auto& child : op.children) {
    CheckMarkToSemi(*child, referenced_bindings);
  }
  for (auto& binding : added_bindings) {
    referenced_bindings.erase(binding);
  }
}

FilterPushdown::FilterPushdown(Optimizer& optimizer)
  : FilterPushdown(optimizer, Options()) {}

FilterPushdown::FilterPushdown(Optimizer& optimizer, Options options)
  : optimizer(optimizer), combiner(optimizer.context), options(options) {}

bool FilterPushdown::BarrierCanPassThrough(LogicalOperatorType type) {
  switch (type) {
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_GET:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return true;
    default:
      return false;
  }
}

std::unique_ptr<LogicalOperator> FilterPushdown::Rewrite(
  std::unique_ptr<LogicalOperator> op) {
  StackDepth::Check();
  D_ASSERT(!combiner.HasFilters());
  if (!BarrierCanPassThrough(op->type)) {
    // this operator can remove rows - barred expressions must be evaluated on
    // top of it instead of below it
    auto barrier_expressions =
      ExtractFilters([](const Filter& f) { return f.has_barrier; });
    if (!barrier_expressions.empty()) {
      auto result = Rewrite(std::move(op));
      return AddLogicalFilter(std::move(result),
                              std::move(barrier_expressions));
    }
  }
  switch (op->type) {
    case LogicalOperatorType::LOGICAL_EXPLAIN:
      if (downCast<LogicalExplain>(*op).explain_type ==
          ExplainType::EXPLAIN_SQL) {
        KeepSearchPredicatesForSQL(*op);
      }
      return FinishPushdown(std::move(op));
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return PushdownAggregate(std::move(op));
    case LogicalOperatorType::LOGICAL_FILTER:
      return PushdownFilter(std::move(op));
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      return PushdownCrossProduct(std::move(op));
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
      return PushdownJoin(std::move(op));
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return PushdownProjection(std::move(op));
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_UNION:
      return PushdownSetOperation(std::move(op));
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      // we can just push directly through these operations without any
      // rewriting
      RewriteChild(*op, 0);
      return op;
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
      return PushdownRecursiveCTE(std::move(op));
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
      // we can't push filters into the materialized CTE (LHS), but we do want
      // to recurse into it
      FilterPushdown pushdown(optimizer, options);
      op->children[0] = pushdown.Rewrite(std::move(op->children[0]));
      // we can push filters into the rest of the query plan (RHS)
      op->children[1] = Rewrite(std::move(op->children[1]));
      return op;
    }
    case LogicalOperatorType::LOGICAL_GET: {
      auto& get = downCast<LogicalGet>(*op);
      if (get.ProjectsAllInput() && !get.ordinality_idx.IsValid()) {
        return PushdownExpansion(std::move(op), get.table_index);
      }
      return PushdownGet(std::move(op));
    }
    case LogicalOperatorType::LOGICAL_LIMIT:
      return PushdownLimit(std::move(op));
    case LogicalOperatorType::LOGICAL_WINDOW:
      return PushdownWindow(std::move(op));
    case LogicalOperatorType::LOGICAL_UNNEST: {
      const auto generated = downCast<LogicalUnnest>(*op).unnest_index;
      return PushdownExpansion(std::move(op), generated);
    }
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return PushdownSecureView(std::move(op));
    default:
      return FinishPushdown(std::move(op));
  }
}

ClientContext& FilterPushdown::GetContext() { return optimizer.GetContext(); }

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownFlippedJoin(
  std::unique_ptr<LogicalOperator> op,
  irs::containers::FlatHashSet<TableIndex>& left_bindings,
  irs::containers::FlatHashSet<TableIndex>& right_bindings) {
  FilterPushdown left_pushdown(optimizer, options);
  FilterPushdown right_pushdown(optimizer, options);
  const auto right_filters = absl::c_stable_partition(
    filters, [&](const std::unique_ptr<Filter>& filter) {
      return JoinSide::GetJoinSide(filter->bindings, left_bindings,
                                   right_bindings) != JoinSide::RIGHT;
    });
  right_pushdown.filters.assign(std::make_move_iterator(right_filters),
                                std::make_move_iterator(filters.end()));
  filters.erase(right_filters, filters.end());
  left_pushdown.RewriteChild(*op, 0);
  right_pushdown.RewriteChild(*op, 1);
  return PushFinalFilters(std::move(op));
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownJoin(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
           op->type == LogicalOperatorType::LOGICAL_ANY_JOIN);
  auto& join = downCast<LogicalJoin>(*op);

  irs::containers::FlatHashSet<TableIndex> left_bindings, right_bindings;
  LogicalJoin::GetTableReferences(*op->children[0], left_bindings);
  LogicalJoin::GetTableReferences(*op->children[1], right_bindings);

  switch (join.join_type) {
    case JoinType::OUTER:
      return PushdownOuterJoin(std::move(op), left_bindings, right_bindings);
    case JoinType::INNER:
      // AsOf joins can't push anything into the RHS, so treat it as a left join
      if (op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
        return PushdownLeftJoin(std::move(op), left_bindings, right_bindings);
      }
      return PushdownInnerJoin(std::move(op), left_bindings, right_bindings);
    case JoinType::LEFT:
      return PushdownLeftJoin(std::move(op), left_bindings, right_bindings);
    case JoinType::MARK:
      return PushdownMarkJoin(std::move(op), left_bindings, right_bindings);
    case JoinType::SINGLE:
      return PushdownSingleJoin(std::move(op), left_bindings, right_bindings);
    case JoinType::SEMI:
    case JoinType::ANTI:
      return PushdownSemiAntiJoin(std::move(op));
    case JoinType::RIGHT:
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      if (op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
        return FinishPushdown(std::move(op));
      }
      return PushdownFlippedJoin(std::move(op), left_bindings, right_bindings);
    default:
      // unsupported join type: stop pushing down
      return FinishPushdown(std::move(op));
  }
}
FilterResult FilterPushdown::PushFilters() {
  for (auto& f : filters) {
    auto result = combiner.AddFilter(std::move(f->filter));
    D_ASSERT(result != FilterResult::UNSUPPORTED);
    if (result == FilterResult::UNSATISFIABLE) {
      // one of the filters is unsatisfiable - abort filter pushdown
      return FilterResult::UNSATISFIABLE;
    }
  }
  filters.clear();
  return FilterResult::SUCCESS;
}

FilterResult FilterPushdown::AddFilter(std::unique_ptr<Expression> expr) {
  if (PushFilters() == FilterResult::UNSATISFIABLE) {
    return FilterResult::UNSATISFIABLE;
  }
  return combiner.AddConjuncts(std::move(expr));
}

FilterResult FilterPushdown::RewriteAndAddFilter(
  std::unique_ptr<Expression> expr, bool require_infallible) {
  LogicalFilter filter(std::move(expr));
  optimizer.rewriter.VisitOperatorWithoutDerivation(filter);
  if (require_infallible &&
      absl::c_any_of(filter.expressions,
                     [](const std::unique_ptr<Expression>& rewritten) {
                       return rewritten->CanThrow();
                     })) {
    return FilterResult::UNSUPPORTED;
  }
  for (auto& rewritten : filter.expressions) {
    if (AddFilter(std::move(rewritten)) == FilterResult::UNSATISFIABLE) {
      return FilterResult::UNSATISFIABLE;
    }
  }
  return FilterResult::SUCCESS;
}

void FilterPushdown::GenerateFilters() {
  if (!filters.empty()) {
    D_ASSERT(!combiner.HasFilters());
    return;
  }
  combiner.GenerateFilters([&](std::unique_ptr<Expression> filter) {
    auto f = std::make_unique<Filter>();
    f->filter = std::move(filter);
    f->ExtractBindings();
    filters.push_back(std::move(f));
  });
}

std::unique_ptr<LogicalOperator> FilterPushdown::AddLogicalFilter(
  std::unique_ptr<LogicalOperator> op,
  std::vector<std::unique_ptr<Expression>> expressions) {
  if (expressions.empty()) {
    // No left expressions, so needn't to add an extra filter operator.
    return op;
  }
  // barred expressions are evaluated after every other expression in the
  // filter, so that they never run on rows that one of the other expressions
  // removes
  absl::c_stable_partition(expressions,
                           [](const std::unique_ptr<Expression>& expr) {
                             return !ExpressionBarrier::Contains(*expr);
                           });
  auto filter = std::make_unique<LogicalFilter>();
  if (op->has_estimated_cardinality) {
    // set the filter's estimated cardinality as the child op's.
    // if the filter is created during the filter pushdown optimization, the
    // estimated cardinality will be later overridden during the join order
    // optimization to a more accurate one. if the filter is created during the
    // statistics propagation, the estimated cardinality won't be set unless set
    // here. assuming the filters introduced during the statistics propagation
    // have little effect in reducing the cardinality, we adopt the the
    // cardinality of the child. this could be improved by MinMax info from the
    // statistics propagation
    filter->SetEstimatedCardinality(op->estimated_cardinality);
  }
  filter->expressions = std::move(expressions);
  filter->children.push_back(std::move(op));
  return std::move(filter);
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushFinalFilters(
  std::unique_ptr<LogicalOperator> op) {
  std::vector<std::unique_ptr<Expression>> expressions;
  expressions.reserve(filters.size());
  for (auto& f : filters) {
    expressions.push_back(std::move(f->filter));
  }

  return AddLogicalFilter(std::move(op), std::move(expressions));
}

std::unique_ptr<LogicalOperator> FilterPushdown::FinishPushdown(
  std::unique_ptr<LogicalOperator> op) {
  // unhandled type, first perform filter pushdown in its children
  for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
    FilterPushdown pushdown(optimizer, options);
    pushdown.RewriteChild(*op, child_idx);
  }
  // now push any existing filters
  return PushFinalFilters(std::move(op));
}

bool FilterPushdown::ExtendScanFilters(Optimizer& optimizer,
                                       std::unique_ptr<LogicalOperator>& op) {
  StackDepth::Check();
  bool extended = false;
  for (auto& child : op->children) {
    extended |= ExtendScanFilters(optimizer, child);
  }
  if (op->type != LogicalOperatorType::LOGICAL_FILTER ||
      op->children[0]->type != LogicalOperatorType::LOGICAL_GET ||
      !downCast<LogicalGet>(*op->children[0]).has_pending_filters) {
    return extended;
  }
  const bool has_estimate = op->has_estimated_cardinality;
  const auto estimate = op->estimated_cardinality;
  downCast<LogicalFilter>(*op).projection_map.clear();
  FilterPushdown pushdown(
    optimizer, {.extends_scan_filters = true, .offers_scan_filters = false});
  op = pushdown.Rewrite(std::move(op));
  if (has_estimate) {
    op->SetEstimatedCardinality(estimate);
  }
  return true;
}

void FilterPushdown::RewriteChild(LogicalOperator& op, idx_t child_idx) {
  LogicalOperatorVisitor::RewriteChild(
    op, child_idx, [&](std::unique_ptr<LogicalOperator>& child) {
      child = Rewrite(std::move(child));
    });
}

void FilterPushdown::Filter::ExtractBindings() {
  bindings.clear();
  LogicalJoin::GetExpressionBindings(*filter, bindings);
  ExtractBarrier();
}

void FilterPushdown::Filter::ExtractBarrier() {
  has_barrier = ExpressionBarrier::Contains(*filter);
}

}  // namespace duckdb
