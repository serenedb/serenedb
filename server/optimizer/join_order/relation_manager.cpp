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

#include "server/optimizer/join_order/relation_manager.hpp"

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/optimizer/join_order/join_relation_set.hpp"
#include "server/optimizer/join_order/optimizer.hpp"
#include "server/optimizer/relation_statistics/helper.hpp"
#include "server/optimizer/relation_statistics/recursion_domain.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/barrier.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/list.hpp"
#include "server/planner/operator/join_side.hpp"
#include "server/planner/operator/join_type.hpp"
#include "server/planner/operator/list.hpp"
#include "server/planner/operator/type.hpp"

namespace duckdb {

SingleJoinRelation::SingleJoinRelation(LogicalOperator& op,
                                       optional_ptr<LogicalOperator> parent,
                                       RelationStats stats)
  : op(op), parent(parent), stats(std::move(stats)) {}

RelationManager::RelationManager(ClientContext& context) : context(context) {}

static bool OperatorNeedsRelation(LogicalOperatorType op_type);
static bool OperatorIsNonReorderable(LogicalOperatorType op_type);

static bool CanReuseAlignedStats(LogicalOperatorType op_type) {
  if (OperatorNeedsRelation(op_type) || OperatorIsNonReorderable(op_type)) {
    return true;
  }
  switch (op_type) {
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_ORDER_BY:
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      return true;
    default:
      return false;
  }
}

const std::vector<RelationStats> RelationManager::GetRelationStats() {
  std::vector<RelationStats> ret;
  for (idx_t i = 0; i < relations.size(); i++) {
    ret.push_back(relations[i]->stats);
  }
  return ret;
}

std::vector<std::unique_ptr<SingleJoinRelation>>
RelationManager::GetRelations() {
  return std::move(relations);
}

idx_t RelationManager::NumRelations() { return relations.size(); }

bool RelationManager::AddRelation(LogicalOperator& op,
                                  optional_ptr<LogicalOperator> parent,
                                  const RelationStats& stats) {
  // if parent is null, then this is a root relation
  // if parent is not null, it should have multiple children
  D_ASSERT(!parent || parent->children.size() >= 2);
  auto aligned_stats = AlignStatsWithRelationRoot(op, stats);
  if (!aligned_stats) {
    stats_complete = false;
    return false;
  }
  auto relation =
    std::make_unique<SingleJoinRelation>(op, parent, std::move(*aligned_stats));
  RelationIndex relation_id(relations.size());

  irs::containers::FlatHashSet<TableIndex> relation_bindings;
  auto table_indexes = op.GetTableIndex();
  auto is_mark =
    op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
    downCast<LogicalComparisonJoin>(op).join_type == JoinType::MARK;
  if (table_indexes.empty() || is_mark) {
    LogicalJoin::GetTableReferences(op, relation_bindings);
  } else {
    relation_bindings.insert(table_indexes.begin(), table_indexes.end());
  }
  for (auto& column : relation->stats.columns) {
    relation_bindings.insert(column.binding.table_index);
  }
  for (auto& binding : relation_bindings) {
    auto entry = relation_mapping.find(binding);
    if (entry == relation_mapping.end()) {
      relation_mapping.emplace(binding, relation_id);
    } else {
      D_ASSERT(entry->second == relation_id);
    }
  }
  RegisterRelationBindings(op, relation_id, relation->stats);
  operator_relations[op] = relation_id;
  op.estimated_cardinality = relation->stats.cardinality;
  op.has_estimated_cardinality = true;
  relations.push_back(std::move(relation));
  return true;
}

std::optional<RelationStats> RelationManager::AlignStatsWithRelationRoot(
  LogicalOperator& op, const RelationStats& stats) {
  auto projected = RelationStatisticsHelper::ProjectOutputStats(stats, op);
  if (projected && (op.children.size() != 1 || CanReuseAlignedStats(op.type))) {
    return projected;
  }
  if (op.children.size() != 1) {
    return {};
  }
  auto child_stats = AlignStatsWithRelationRoot(*op.children[0], stats);
  if (!child_stats) {
    return {};
  }
  std::vector<std::reference_wrapper<const RelationStats>> children{
    *child_stats};
  auto derived =
    RelationStatisticsHelper::ExtractOperatorStats(op, context, children);
  if (derived) {
    return derived;
  }

  return {};
}

bool RelationManager::HasCompleteStats() const { return stats_complete; }

void RelationManager::RegisterRelationBindings(LogicalOperator& op,
                                               RelationIndex relation_id,
                                               const RelationStats& stats) {
  auto bindings = op.GetColumnBindings();
  stats.Verify(bindings);
  for (idx_t column_idx = 0; column_idx < bindings.size(); column_idx++) {
    auto normalized =
      ColumnBinding(TableIndex(relation_id.index), ProjectionIndex(column_idx));
    auto entry = normalized_bindings.find(bindings[column_idx]);
    if (entry == normalized_bindings.end()) {
      normalized_bindings.emplace(bindings[column_idx], normalized);
    } else {
      D_ASSERT(entry->second == normalized);
    }
  }
}

bool RelationManager::TryNormalizeBinding(ColumnBinding binding,
                                          ColumnBinding& normalized) const {
  auto entry = normalized_bindings.find(binding);
  if (entry == normalized_bindings.end()) {
    return false;
  }
  normalized = entry->second;
  return true;
}

static bool OperatorNeedsRelation(LogicalOperatorType op_type) {
  switch (op_type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
    case LogicalOperatorType::LOGICAL_CHUNK_GET:
    case LogicalOperatorType::LOGICAL_GET:
    case LogicalOperatorType::LOGICAL_UNNEST:
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
    case LogicalOperatorType::LOGICAL_WINDOW:
    case LogicalOperatorType::LOGICAL_SAMPLE:
    case LogicalOperatorType::LOGICAL_LIMIT:
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return true;
    default:
      return false;
  }
}

static bool OperatorIsNonReorderable(LogicalOperatorType op_type) {
  switch (op_type) {
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    // DML operators have side effects and must never be reordered away or
    // passed through (a correlated trigger body can place an
    // INSERT/UPDATE/DELETE mid-plan, as a cross-product child for example).
    case LogicalOperatorType::LOGICAL_INSERT:
    case LogicalOperatorType::LOGICAL_UPDATE:
    case LogicalOperatorType::LOGICAL_DELETE:
      return true;
    default:
      return false;
  }
}

bool ExpressionContainsColumnRef(const Expression& root_expr) {
  bool contains_column_ref = false;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    root_expr, [&](const BoundColumnRefExpression& colref) {
  // Here you have a filter on a single column in a table. Return a binding for
  // the column being filtered on so the filter estimator knows what HLL count
  // to pull
#ifdef DEBUG
      (void)colref.Depth();
      D_ASSERT(colref.Depth() == 0);
      D_ASSERT(colref.Binding().table_index.IsValid());
#endif
      // map the base table index to the relation index
      // used by the JoinOrderOptimizer
      contains_column_ref = true;
    });
  return contains_column_ref;
}

static void PinFilterAfterLeftJoin(FilterInfo& filter,
                                   JoinRelationSet& nullable_set,
                                   JoinRelationSet& left_join_set,
                                   JoinRelationSetManager& set_manager) {
  if (JoinRelationSet::Intersects(filter.set.get(), nullable_set)) {
    filter.set = set_manager.Union(filter.set.get(), left_join_set);
    filter.must_remain_filter |= filter.from_logical_filter;
  }
  if (filter.left_set &&
      JoinRelationSet::Intersects(*filter.left_set, nullable_set)) {
    filter.left_set = &set_manager.Union(*filter.left_set, left_join_set);
  }
  if (filter.right_set &&
      JoinRelationSet::Intersects(*filter.right_set, nullable_set)) {
    filter.right_set = &set_manager.Union(*filter.right_set, left_join_set);
  }
}

static bool ContainsRecurringCTERef(const LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF &&
      downCast<LogicalCTERef>(op).is_recurring) {
    return true;
  }
  for (auto& child : op.children) {
    if (ContainsRecurringCTERef(*child)) {
      return true;
    }
  }
  return false;
}

static bool IsLeftJoinWithRecurring(const LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
      downCast<LogicalComparisonJoin>(op).join_type != JoinType::LEFT) {
    return false;
  }
  optional_ptr<const LogicalOperator> right = *op.children[1];
  while (right->children.size() == 1) {
    right = *right->children[0];
  }
  return right->type == LogicalOperatorType::LOGICAL_CTE_REF &&
         downCast<LogicalCTERef>(*right).is_recurring;
}

static bool IsMarkFilterInPlace(const LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  return (join.join_type == JoinType::SEMI ||
          join.join_type == JoinType::ANTI) &&
         join.mark_index.IsValid() && join.HasProjectionMap();
}

static bool JoinIsReorderable(LogicalOperator& op, bool in_recursive_cte) {
  if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
    return true;
  }

  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    if (join.HasProjectionMap()) {
      return false;
    }
    if (in_recursive_cte &&
        (join.join_type == JoinType::LEFT || join.join_type == JoinType::SEMI ||
         join.join_type == JoinType::ANTI) &&
        ContainsRecurringCTERef(*join.children[1])) {
      return false;
    }
    switch (join.join_type) {
      case JoinType::INNER:
      case JoinType::SEMI:
      case JoinType::LEFT:
      case JoinType::ANTI:
        for (auto& cond : join.conditions) {
          if (cond.IsComparison() &&
              ExpressionContainsColumnRef(cond.GetLHS()) &&
              ExpressionContainsColumnRef(cond.GetRHS())) {
            return true;
          }
        }
        return false;
      default:
        return false;
    }
  }
  return false;
}

static bool IsProjectedRecursiveCTERef(const LogicalOperator& op,
                                       const JoinOrderOptimizer& optimizer) {
  if (optimizer.recurring_stats.empty()) {
    return false;
  }
  optional_ptr<const LogicalOperator> source = op;
  while (source->children.size() == 1) {
    if (OperatorIsNonReorderable(source->type) ||
        (OperatorNeedsRelation(source->type) &&
         source->type != LogicalOperatorType::LOGICAL_PROJECTION)) {
      return false;
    }
    source = source->children[0].get();
  }
  if (source->type != LogicalOperatorType::LOGICAL_CTE_REF) {
    return false;
  }
  auto& cte_ref = downCast<LogicalCTERef>(*source);
  return optimizer.recurring_stats.contains(cte_ref.cte_index);
}

static bool RecursiveCTERefCanReorder(optional_ptr<LogicalOperator> parent) {
  if (!parent || parent->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return false;
  }
  auto& join = downCast<LogicalComparisonJoin>(*parent);
  idx_t range_count = 0;
  return join.HasEquality(range_count);
}

static bool HasNonReorderableChild(LogicalOperator& op, bool in_recursive_cte) {
  LogicalOperator* tmp = &op;
  while (tmp->children.size() == 1) {
    if (OperatorNeedsRelation(tmp->type) ||
        OperatorIsNonReorderable(tmp->type)) {
      return true;
    }
    tmp = tmp->children[0].get();
    if (tmp->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
      if (!JoinIsReorderable(*tmp, in_recursive_cte)) {
        return true;
      }
    }
  }
  return tmp->children.empty();
}

static std::optional<RelationStats> CombineNonReorderableStats(
  LogicalOperator& op, const std::vector<RelationStats>& child_stats,
  ClientContext& context) {
  if (child_stats.size() != op.children.size()) {
    return {};
  }
  std::vector<std::reference_wrapper<const RelationStats>> child_references;
  for (idx_t child_idx = 0; child_idx < child_stats.size(); child_idx++) {
    if (!child_stats[child_idx].stats_initialized ||
        !child_stats[child_idx].MatchesBindings(
          op.children[child_idx]->GetColumnBindings())) {
      return {};
    }
    child_references.push_back(child_stats[child_idx]);
  }
  auto derived = RelationStatisticsHelper::ExtractOperatorStats(
    op, context, child_references);
  if (derived) {
    if (IsLeftJoinWithRecurring(op)) {
      derived->cardinality = child_stats[0].cardinality;
    }
    return derived;
  }

  RelationStats result;
  result.cardinality = 0;
  result.stats_initialized = true;
  for (auto& stats : child_stats) {
    result.cardinality = std::max(result.cardinality, stats.cardinality);
  }
  if (op.type == LogicalOperatorType::LOGICAL_UNION) {
    auto& setop = downCast<LogicalSetOperation>(op);
    if (setop.setop_all) {
      result.cardinality = 0;
      for (auto& stats : child_stats) {
        result.cardinality += stats.cardinality;
      }
    }
  } else if (op.type == LogicalOperatorType::LOGICAL_INTERSECT &&
             child_stats.size() == 2) {
    result.cardinality =
      std::min(child_stats[0].cardinality, child_stats[1].cardinality);
  } else if (op.type == LogicalOperatorType::LOGICAL_EXCEPT &&
             child_stats.size() == 2) {
    result.cardinality = child_stats[0].cardinality;
  } else if (op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN &&
             child_stats.size() == 2) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    result.cardinality =
      join.join_type == JoinType::RIGHT || join.join_type == JoinType::OUTER
        ? child_stats[1].cardinality
        : child_stats[0].cardinality;
  }

  auto bindings = op.GetColumnBindings();
  auto ordinal_set_output = op.type == LogicalOperatorType::LOGICAL_UNION ||
                            op.type == LogicalOperatorType::LOGICAL_INTERSECT ||
                            op.type == LogicalOperatorType::LOGICAL_EXCEPT;
  std::vector<RelationColumnLookup> lookups;
  lookups.reserve(child_stats.size());
  for (auto& stats : child_stats) {
    lookups.emplace_back(stats);
  }
  for (idx_t column_idx = 0; column_idx < bindings.size(); column_idx++) {
    optional_ptr<const RelationColumnStats> source;
    for (auto& lookup : lookups) {
      source = lookup.GetColumnStats(bindings[column_idx]);
      if (source) {
        break;
      }
    }
    if (!source && ordinal_set_output && !child_stats.empty() &&
        column_idx < child_stats[0].columns.size()) {
      source = child_stats[0].columns[column_idx];
    }
    if (!source) {
      return {};
    }
    result.columns.emplace_back(bindings[column_idx], source->distinct_count,
                                source->name);
  }
  result.Verify(bindings);
  return result;
}

static constexpr double RECURSION_STEPS = 1000;

static idx_t ToRowCount(double rows) {
  static constexpr double MAX_ROWS = 1e18;
  return LossyNumericCast<idx_t>(std::min(rows, MAX_ROWS));
}

static void SetRecursionStats(RelationStats& stats,
                              const RecursionDomain& domain, double rows) {
  D_ASSERT(stats.columns.size() == domain.column_values.size());
  stats.cardinality = ToRowCount(rows);
  for (idx_t i = 0; i < stats.columns.size(); i++) {
    stats.columns[i].distinct_count = DistinctCount(
      ToRowCount(std::min(domain.column_values[i].value_or(rows), rows)),
      DistinctCountSource::CARDINALITY);
  }
}

static void OptimizeChild(JoinOrderOptimizer& optimizer, LogicalOperator& op,
                          idx_t child_idx, RelationStats& stats,
                          ChildSelections& selections) {
  LogicalOperatorVisitor::RewriteChild(
    op, child_idx, [&](std::unique_ptr<LogicalOperator>& child) {
      child = optimizer.Optimize(std::move(child), &stats);
    });
  selections.Restore();
}

bool RelationManager::AddRelationWithChildren(
  JoinOrderOptimizer& optimizer, LogicalOperator& op, LogicalOperator& input_op,
  optional_ptr<LogicalOperator> parent, RelationStats& child_stats,
  ChildSelections& selections,
  std::vector<std::reference_wrapper<LogicalOperator>>& datasource_filters) {
  D_ASSERT(!op.children.empty());
  auto child_optimizer = optimizer.CreateChildOptimizer();
  OptimizeChild(child_optimizer, op, 0, child_stats, selections);
  std::vector<std::reference_wrapper<const RelationStats>> children_stats{
    child_stats};
  auto operator_stats =
    RelationStatisticsHelper::ExtractOperatorStats(op, context, children_stats);
  if (!operator_stats) {
    stats_complete = false;
    return false;
  }
  if (!datasource_filters.empty()) {
    operator_stats->cardinality =
      LossyNumericCast<idx_t>(static_cast<double>(operator_stats->cardinality) *
                              RelationStatisticsHelper::DEFAULT_SELECTIVITY);
  }
  return AddRelation(input_op, parent, *operator_stats);
}

static bool RemovesDuplicates(const LogicalOperator& op) {
  return op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
         downCast<LogicalAggregate>(op).removes_duplicates;
}

static bool PassesThrough(const LogicalOperator& op) {
  return op.children.size() == 1 && !OperatorNeedsRelation(op.type) &&
         !OperatorIsNonReorderable(op.type);
}

bool RelationManager::ExtractJoinRelations(
  JoinOrderOptimizer& optimizer, LogicalOperator& input_op,
  std::vector<std::reference_wrapper<LogicalOperator>>& filter_operators,
  optional_ptr<LogicalOperator> parent) {
  ChildSelections selections;
  const auto can_reorder =
    ExtractRelations(optimizer, input_op, filter_operators, parent, selections);
  selections.Restore();
  return can_reorder;
}

bool RelationManager::ExtractRelations(
  JoinOrderOptimizer& optimizer, LogicalOperator& input_op,
  std::vector<std::reference_wrapper<LogicalOperator>>& filter_operators,
  optional_ptr<LogicalOperator> parent, ChildSelections& selections) {
  StackDepth::Check();
  in_recursive_cte = !optimizer.recurring_stats.empty();
  optional_ptr<LogicalOperator> op = &input_op;
  std::vector<std::reference_wrapper<LogicalOperator>> datasource_filters;
  // pass through single child operators (but never past a non-reorderable op
  // such as a DML node, which must be preserved as its own relation rather than
  // skipped over and dropped during reconstruction)
  while (PassesThrough(*op)) {
    selections.Add({*op, 0});
    if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
      if (HasNonReorderableChild(*op, in_recursive_cte)) {
        datasource_filters.push_back(*op);
      }
      filter_operators.push_back(*op);
    }
    op = op->children[0].get();
  }
  bool non_reorderable_operation = false;
  if (OperatorIsNonReorderable(op->type)) {
    // set operation, optimize separately in children
    non_reorderable_operation = true;
  }

  if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    if (JoinIsReorderable(*op, in_recursive_cte)) {
      // extract join conditions from inner join
      filter_operators.push_back(*op);
    } else {
      non_reorderable_operation = true;
    }
  }
  if (non_reorderable_operation) {
    // we encountered a non-reordable operation (setop or non-inner join)
    // we do not reorder non-inner joins yet, however we do want to expand the
    // potential join graph around them non-inner joins are also tricky because
    // we can't freely make conditions through them e.g. suppose we have (left
    // LEFT OUTER JOIN right WHERE right IS NOT NULL), the join can generate new
    // NULL values in the right side, so pushing this condition through the join
    // leads to incorrect results for this reason, we just start a new
    // JoinOptimizer pass in each of the children of the join stats.cardinality
    // will be initiated to highest cardinality of the children.
    std::vector<RelationStats> children_stats;
    for (idx_t child_idx = 0; child_idx < op->children.size(); child_idx++) {
      auto stats = RelationStats();
      auto child_optimizer = optimizer.CreateChildOptimizer();
      OptimizeChild(child_optimizer, *op, child_idx, stats, selections);
      children_stats.push_back(stats);
    }

    auto combined_stats =
      CombineNonReorderableStats(*op, children_stats, context);
    if (!combined_stats) {
      stats_complete = false;
      return false;
    }
    const bool filters_in_place = IsMarkFilterInPlace(*op);
    const auto unfiltered = combined_stats->cardinality;
    if (filters_in_place || !datasource_filters.empty()) {
      combined_stats->cardinality = (idx_t)std::max(
        (double)1,
        double(unfiltered) * RelationStatisticsHelper::DEFAULT_SELECTIVITY);
    }
    op->SetEstimatedCardinality(filters_in_place ? combined_stats->cardinality
                                                 : unfiltered);
    return AddRelation(input_op, parent, *combined_stats);
  }

  switch (op->type) {
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
      // optimize children
      RelationStats child_stats;
      auto child_optimizer = optimizer.CreateChildOptimizer();
      OptimizeChild(child_optimizer, *op, 0, child_stats, selections);
      auto& aggr = downCast<LogicalAggregate>(*op);
      const bool counts_duplicates =
        optimizer.counts_duplicates || &input_op != op.get();
      auto operator_stats = RelationStatisticsHelper::ExtractAggregationStats(
        aggr, child_stats, counts_duplicates);
      if (!operator_stats) {
        stats_complete = false;
        return false;
      }
      // the extracted cardinality should be set for aggregate
      aggr.SetEstimatedCardinality(operator_stats->cardinality);
      if (!datasource_filters.empty() && !aggr.removes_duplicates) {
        operator_stats->cardinality = LossyNumericCast<idx_t>(
          static_cast<double>(operator_stats->cardinality) *
          RelationStatisticsHelper::DEFAULT_SELECTIVITY);
      }
      return AddRelation(input_op, parent, *operator_stats);
    }
    case LogicalOperatorType::LOGICAL_WINDOW: {
      // optimize children
      RelationStats child_stats;
      auto child_optimizer = optimizer.CreateChildOptimizer();
      OptimizeChild(child_optimizer, *op, 0, child_stats, selections);
      auto& window = downCast<LogicalWindow>(*op);
      auto operator_stats =
        RelationStatisticsHelper::ExtractWindowStats(window, child_stats);
      if (!operator_stats) {
        stats_complete = false;
        return false;
      }
      // the extracted cardinality should be set for window
      window.SetEstimatedCardinality(operator_stats->cardinality);
      if (!datasource_filters.empty()) {
        operator_stats->cardinality = LossyNumericCast<idx_t>(
          static_cast<double>(operator_stats->cardinality) *
          RelationStatisticsHelper::DEFAULT_SELECTIVITY);
      }
      return AddRelation(input_op, parent, *operator_stats);
    }
    case LogicalOperatorType::LOGICAL_LIMIT: {
      RelationStats stats;
      auto child_optimizer = optimizer.CreateChildOptimizer();
      child_optimizer.counts_duplicates = true;
      OptimizeChild(child_optimizer, *op, 0, stats, selections);
      if (!stats.stats_initialized) {
        stats_complete = false;
        return false;
      }
      auto& limit = downCast<LogicalLimit>(*op);
      if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
        stats.cardinality =
          std::min(limit.limit_val.GetConstantValue(), stats.cardinality);
      }
      limit.SetEstimatedCardinality(stats.cardinality);
      if (!datasource_filters.empty()) {
        stats.cardinality =
          std::max<idx_t>(1, LossyNumericCast<idx_t>(
                               static_cast<double>(stats.cardinality) *
                               RelationStatisticsHelper::DEFAULT_SELECTIVITY));
      }
      return AddRelation(input_op, parent, stats);
    }
    case LogicalOperatorType::LOGICAL_SECURE_VIEW: {
      RelationStats child_stats;
      auto child_optimizer = optimizer.CreateChildOptimizer();
      op->children[0] =
        child_optimizer.Optimize(std::move(op->children[0]), &child_stats);
      auto& secure_view = downCast<LogicalSecureView>(*op);
      RelationStats stats;
      stats.cardinality = secure_view.EstimateCardinality(context);
      secure_view.SetEstimatedCardinality(stats.cardinality);
      stats.table_name = Identifier(secure_view.view_name);
      stats.stats_initialized = true;
      if (secure_view.propagate_statistics) {
        stats.filter_strength = child_stats.filter_strength;
      }
      RelationColumnLookup child_columns(child_stats);
      for (auto& binding : secure_view.GetColumnBindings()) {
        auto child_column = child_columns.GetColumnStats(binding);
        auto name = child_column ? child_column->name : Identifier();
        if (child_column && secure_view.propagate_statistics) {
          stats.columns.emplace_back(binding, child_column->distinct_count,
                                     std::move(name));
        } else {
          DistinctCount domain(std::max<idx_t>(stats.cardinality, 1),
                               DistinctCountSource::CARDINALITY);
          stats.columns.emplace_back(binding, domain, std::move(name));
        }
      }
      if (!datasource_filters.empty()) {
        stats.cardinality = LossyNumericCast<idx_t>(
          static_cast<double>(stats.cardinality) *
          RelationStatisticsHelper::DEFAULT_SELECTIVITY);
      }
      return AddRelation(input_op, parent, stats);
    }
    case LogicalOperatorType::LOGICAL_UNNEST: {
      // optimize children of unnest
      RelationStats child_stats;
      return AddRelationWithChildren(optimizer, *op, input_op, parent,
                                     child_stats, selections,
                                     datasource_filters);
    }
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
      auto& join = downCast<LogicalComparisonJoin>(*op);
      // Adding relations of the left side to the current join order optimizer
      bool can_reorder_left =
        ExtractJoinRelations(optimizer, *op->children[0], filter_operators, op);
      bool can_reorder_right = true;
      // For semi & anti joins, you only reorder relations in the left side of
      // the join. We do not want to reorder a relation A into the right side
      // because then all column bindings A from A will be lost after the semi
      // or anti join

      // We cannot reorder a relation B out of the right side because any
      // filter/join in the right side between a relation B and another RHS
      // relation will be invalid. The semi join will remove all right column
      // bindings,

      // So we treat the right side of left join as its own relation so no
      // relations are pushed into the right side, or taken out of the right
      // side.
      if (join.join_type == JoinType::SEMI ||
          join.join_type == JoinType::ANTI ||
          join.join_type == JoinType::LEFT) {
        RelationStats child_stats;
        // optimize the child and copy the stats
        auto child_optimizer = optimizer.CreateChildOptimizer();
        OptimizeChild(child_optimizer, *op, 1, child_stats, selections);
        if (!AddRelation(*op->children[1], op, child_stats)) {
          return false;
        }
        auto right_child_bindings = op->children[1]->GetColumnBindings();
        for (auto& bindings : right_child_bindings) {
          relation_mapping[bindings.table_index] =
            RelationIndex(relations.size() - 1);
        }
      } else {
        can_reorder_right = ExtractJoinRelations(optimizer, *op->children[1],
                                                 filter_operators, op);
      }
      return can_reorder_left && can_reorder_right;
    }
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
      bool can_reorder_left =
        ExtractJoinRelations(optimizer, *op->children[0], filter_operators, op);
      bool can_reorder_right =
        ExtractJoinRelations(optimizer, *op->children[1], filter_operators, op);
      return can_reorder_left && can_reorder_right;
    }
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN: {
      auto& dummy_scan = downCast<LogicalDummyScan>(*op);
      auto stats =
        RelationStatisticsHelper::ExtractDummyScanStats(dummy_scan, context);
      return AddRelation(input_op, parent, stats);
    }
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET: {
      // base table scan, add to set of relations.
      // create empty stats for dummy scan or logical expression get
      auto& expression_get = downCast<LogicalExpressionGet>(*op);
      auto stats = RelationStatisticsHelper::ExtractExpressionGetStats(
        expression_get, context);
      return AddRelation(input_op, parent, stats);
    }
    case LogicalOperatorType::LOGICAL_CHUNK_GET: {
      auto stats = RelationStatisticsHelper::ExtractColumnDataGetStats(
        downCast<LogicalColumnDataGet>(*op), context);
      return AddRelation(input_op, parent, stats);
    }
    case LogicalOperatorType::LOGICAL_GET: {
      // TODO: Get stats from a logical GET
      auto& get = downCast<LogicalGet>(*op);
      // this is a get that *most likely* has a function (like unnest or
      // json_each). there are new bindings for output of the function, but
      // child bindings also exist, and can be used in joins
      if (!op->children.empty()) {
        RelationStats child_stats;
        return AddRelationWithChildren(optimizer, *op, input_op, parent,
                                       child_stats, selections,
                                       datasource_filters);
      }
      auto stats = RelationStatisticsHelper::ExtractGetStats(get, context);
      // if there is another logical filter that could not be pushed down into
      // the table scan, apply another selectivity.
      get.SetEstimatedCardinality(stats.cardinality);
      if (!datasource_filters.empty()) {
        stats.cardinality = (idx_t)std::max(
          (double)1, double(stats.cardinality) *
                       RelationStatisticsHelper::DEFAULT_SELECTIVITY);
      }
      return AddRelation(input_op, parent, stats);
    }
    case LogicalOperatorType::LOGICAL_PROJECTION: {
      RelationStats child_stats;
      // optimize the child and copy the stats
      auto child_optimizer = optimizer.CreateChildOptimizer();
      child_optimizer.counts_duplicates =
        (optimizer.counts_duplicates || &input_op != op.get()) &&
        RemovesDuplicates(*op->children[0]);
      OptimizeChild(child_optimizer, *op, 0, child_stats, selections);
      auto& proj = downCast<LogicalProjection>(*op);
      // Projection can create columns so we need to add them here
      auto proj_stats =
        RelationStatisticsHelper::ExtractProjectionStats(proj, child_stats);
      if (!proj_stats) {
        stats_complete = false;
        return false;
      }
      proj.SetEstimatedCardinality(proj_stats->cardinality);
      if (!AddRelation(input_op, parent, *proj_stats)) {
        return false;
      }
      // A projection must preserve the recursive reference's join-order
      // restriction.
      return !IsProjectedRecursiveCTERef(proj, optimizer) ||
             RecursiveCTERefCanReorder(parent);
    }
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT: {
      // optimize the child and copy the stats
      auto& empty_result = downCast<LogicalEmptyResult>(*op);
      // Projection can create columns so we need to add them here
      auto stats =
        RelationStatisticsHelper::ExtractEmptyResultStats(empty_result);
      empty_result.SetEstimatedCardinality(stats.cardinality);
      return AddRelation(input_op, parent, stats);
    }
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE: {
      RelationStats lhs_stats;
      // optimize the lhs child and copy the stats
      auto lhs_optimizer = optimizer.CreateChildOptimizer();
      OptimizeChild(lhs_optimizer, *op, 0, lhs_stats, selections);
      // optimize the rhs child
      auto rhs_optimizer = optimizer.CreateChildOptimizer();
      auto table_index = downCast<LogicalCTE>(*op).table_index;

      auto child_1_card =
        lhs_stats.stats_initialized ? lhs_stats.cardinality : 0;
      const bool is_recursive =
        op->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE;
      RecursionDomain domain;
      bool added_recurring = false;
      if (is_recursive) {
        domain = GetRecursionDomain(
          context, downCast<LogicalRecursiveCTE>(*op), lhs_stats,
          [&](TableIndex index) {
            return rhs_optimizer.GetMaterializedCTEStats(index);
          });
        auto recurring = lhs_stats;
        if (recurring.stats_initialized) {
          const auto first_rows = static_cast<double>(child_1_card);
          SetRecursionStats(
            recurring, domain,
            std::max(domain.rows.value_or(first_rows * RECURSION_STEPS),
                     first_rows + 1));
        }
        added_recurring =
          rhs_optimizer.recurring_stats.emplace(table_index, recurring).second;
      }
      const auto added_stats = rhs_optimizer.AddMaterializedCTEStats(
        table_index, std::move(lhs_stats));
      RelationStats rhs_stats;
      OptimizeChild(rhs_optimizer, *op, 1, rhs_stats, selections);
      if (added_stats) {
        rhs_optimizer.RemoveMaterializedCTEStats(table_index);
      }
      if (added_recurring) {
        rhs_optimizer.recurring_stats.erase(table_index);
      }

      // create the stats for the CTE
      double rows = rhs_stats.stats_initialized
                      ? static_cast<double>(rhs_stats.cardinality)
                      : 0;
      if (is_recursive) {
        rows = static_cast<double>(child_1_card) + rows * RECURSION_STEPS;
        rows = std::min(rows, domain.rows.value_or(rows));
      }
      op->SetEstimatedCardinality(ToRowCount(rows));
      auto output_stats =
        RelationStatisticsHelper::ProjectOutputStats(rhs_stats, input_op);
      if (!output_stats) {
        output_stats =
          RelationStatisticsHelper::RebindOutputStats(rhs_stats, input_op);
      }
      if (output_stats && is_recursive) {
        SetRecursionStats(*output_stats, domain, rows);
      }
      if (!output_stats || !AddRelation(input_op, parent, *output_stats)) {
        stats_complete = false;
      }

      return false;
    }
    case LogicalOperatorType::LOGICAL_CTE_REF: {
      auto& cte_ref = downCast<LogicalCTERef>(*op);
      const auto recursion = optimizer.recurring_stats.find(cte_ref.cte_index);
      const bool is_recursive = recursion != optimizer.recurring_stats.end();
      D_ASSERT(is_recursive || !cte_ref.is_recurring);
      auto cte_stats = cte_ref.is_recurring
                         ? recursion->second
                         : optimizer.GetMaterializedCTEStats(cte_ref.cte_index);
      auto rebound_stats =
        RelationStatisticsHelper::RebindOutputStats(cte_stats, cte_ref);
      if (!rebound_stats) {
        stats_complete = false;
        return false;
      }
      cte_ref.SetEstimatedCardinality(cte_stats.cardinality);
      if (!AddRelation(input_op, parent, *rebound_stats)) {
        return false;
      }

      if (is_recursive) {
        // Only let recursive CTE references participate in join reordering when
        // they sit directly under an equality comparison join. This still
        // enables the reusable recursive hash-join case, while avoiding broader
        // reorderings that let residual/range predicates drive the
        // reconstructed join tree into expensive range-join plans.
        return RecursiveCTERefCanReorder(parent);
      }
      return true;
    }
    default:
      return false;
  }
}

void RelationManager::GetColumnBindingsFromExpression(
  const Expression& expression, column_binding_set_t& column_bindings) {
  if (expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    // Here you have a filter on a single column in a table. Return a binding
    // for the column being filtered on so the filter estimator knows what HLL
    // count to pull
    auto& colref = downCast<BoundColumnRefExpression>(expression);
    D_ASSERT(colref.Depth() == 0);
    D_ASSERT(colref.Binding().table_index.IsValid());
    ColumnBinding normalized;
    if (!TryNormalizeBinding(colref.Binding(), normalized)) {
      return;
    }
    column_bindings.insert(normalized);
  }

  // TODO: handle inequality filters with functions.
  ExpressionIterator::EnumerateChildren(
    expression, [&](const Expression& expr) {
      GetColumnBindingsFromExpression(expr, column_bindings);
    });
}

void RelationManager::GetColumnBindingsFromOperator(
  LogicalOperator& op, column_binding_set_t& column_bindings) {
  for (auto& binding : op.GetColumnBindings()) {
    ColumnBinding normalized;
    if (!TryNormalizeBinding(binding, normalized)) {
      continue;
    }
    column_bindings.insert(normalized);
  }
}

void RelationManager::BindToJoinInputs(FilterInfo& condition,
                                       LogicalComparisonJoin& join,
                                       JoinRelationSetManager& set_manager) {
  column_binding_set_t left_bindings;
  column_binding_set_t right_bindings;
  GetColumnBindingsFromOperator(*join.children[0], left_bindings);
  GetColumnBindingsFromOperator(*join.children[1], right_bindings);
  auto left = GetJoinRelations(left_bindings, set_manager);
  auto right = GetJoinRelations(right_bindings, set_manager);
  if (!JoinRelationSet::Intersects(condition.set, *left) ||
      !JoinRelationSet::Intersects(condition.set, *right)) {
    return;
  }
  condition.set = set_manager.Union(*left, *right);
  if (!condition.from_residual_predicate) {
    condition.SetLeftSet(left);
    condition.SetRightSet(right);
  }
}

static bool BindingsAreSubset(const column_binding_set_t& bindings,
                              const column_binding_set_t& super) {
  if (bindings.empty()) {
    return false;
  }
  for (auto& binding : bindings) {
    if (super.find(binding) == super.end()) {
      return false;
    }
  }
  return true;
}

optional_ptr<JoinRelationSet> RelationManager::GetJoinRelations(
  column_binding_set_t& column_bindings, JoinRelationSetManager& set_manager) {
  optional_ptr<JoinRelationSet> ret = set_manager.GetEmptyJoinRelationSet();
  for (auto& binding : column_bindings) {
    // binding.table_index stores a RelationIndex wrapped in a TableIndex
    optional_ptr<JoinRelationSet> binding_set =
      set_manager.GetJoinRelation(RelationIndex(binding.table_index.index));
    ret = set_manager.Union(*ret, *binding_set);
  }
  return *ret;
}

bool RelationManager::ExtractBindings(
  const Expression& expression,
  irs::containers::FlatHashSet<RelationIndex>& bindings) {
  if (expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    auto& colref = downCast<BoundColumnRefExpression>(expression);
    D_ASSERT(colref.Depth() == 0);
    D_ASSERT(colref.Binding().table_index.IsValid());
    // map the base table index to the relation index used by the
    // JoinOrderOptimizer
    if (expression.GetAlias() == "SUBQUERY" &&
        relation_mapping.find(colref.Binding().table_index) ==
          relation_mapping.end()) {
      // most likely a BoundSubqueryExpression that was created from an
      // uncorrelated subquery Here we return true and don't fill the bindings,
      // the expression can be reordered. A filter will be created using this
      // expression, and pushed back on top of the parent operator during plan
      // reconstruction
      return true;
    }
    if (relation_mapping.find(colref.Binding().table_index) !=
        relation_mapping.end()) {
      bindings.insert(relation_mapping[colref.Binding().table_index]);
    }
  }
  if (expression.GetExpressionType() == ExpressionType::BOUND_REF) {
    // bound expression, clear bindings as we can't use this
    bindings.clear();
    return false;
  }
  D_ASSERT(expression.GetExpressionType() != ExpressionType::SUBQUERY);
  bool can_reorder = true;
  ExpressionIterator::EnumerateChildren(
    expression, [&](const Expression& expr) {
      if (!ExtractBindings(expr, bindings)) {
        can_reorder = false;
        return;
      }
    });
  return can_reorder;
}

JoinOrderExtraction RelationManager::ExtractEdges(
  LogicalOperator& op,
  std::vector<std::reference_wrapper<LogicalOperator>>& filter_operators,
  JoinRelationSetManager& set_manager) {
  // now that we know we are going to perform join ordering we actually extract
  // the filters, eliminating duplicate filters in the process
  JoinOrderExtraction result;
  auto& filters_and_bindings = result.filters;
  auto& join_operators = result.join_operators;
  reference_map_t<LogicalOperator, std::vector<idx_t>> operator_predicates;
  reference_map_t<LogicalOperator, std::vector<JoinCondition>>
    operator_conditions;
  expression_set_t filter_set;
  auto is_new_filter = [&](const Expression& expr) {
    return expr.IsVolatile() || filter_set.insert(expr).second;
  };
  auto normalize_conditions =
    [&](LogicalComparisonJoin& join,
        const column_binding_set_t& semantic_left_bindings,
        const column_binding_set_t& semantic_right_bindings) {
      std::vector<JoinCondition> result;
      for (auto& condition : join.conditions) {
        if (!condition.IsComparison()) {
          result.push_back(condition.Copy());
          continue;
        }
        column_binding_set_t left_bindings;
        column_binding_set_t right_bindings;
        GetColumnBindingsFromExpression(condition.GetLHS(), left_bindings);
        GetColumnBindingsFromExpression(condition.GetRHS(), right_bindings);
        auto lhs_is_left =
          BindingsAreSubset(left_bindings, semantic_left_bindings);
        auto lhs_is_right =
          BindingsAreSubset(left_bindings, semantic_right_bindings);
        auto rhs_is_left =
          BindingsAreSubset(right_bindings, semantic_left_bindings);
        auto rhs_is_right =
          BindingsAreSubset(right_bindings, semantic_right_bindings);
        if ((!lhs_is_left || !rhs_is_right) &&
            (!lhs_is_right || !rhs_is_left)) {
          result.emplace_back(
            JoinCondition::CreateExpression(condition.Copy()));
          continue;
        }
        auto copy = condition.Copy();
        if (lhs_is_right) {
          copy.Swap();
        }
        result.push_back(std::move(copy));
      }
      return result;
    };
  auto get_semantic_sets =
    [&](const std::vector<JoinCondition>& conditions,
        const column_binding_set_t& semantic_left_bindings,
        const column_binding_set_t& semantic_right_bindings) {
      column_binding_set_t left_bindings;
      column_binding_set_t right_bindings;
      for (auto& condition : conditions) {
        column_binding_set_t condition_bindings;
        if (condition.IsComparison()) {
          GetColumnBindingsFromExpression(condition.GetLHS(),
                                          condition_bindings);
          GetColumnBindingsFromExpression(condition.GetRHS(),
                                          condition_bindings);
        } else {
          GetColumnBindingsFromExpression(condition.GetJoinExpression(),
                                          condition_bindings);
        }
        for (auto& binding : condition_bindings) {
          if (semantic_right_bindings.count(binding)) {
            right_bindings.insert(binding);
          } else if (semantic_left_bindings.count(binding)) {
            left_bindings.insert(binding);
          } else {
            throw InternalException(
              "Non-inner join condition references a binding outside both "
              "inputs");
          }
        }
      }
      return std::make_pair(GetJoinRelations(left_bindings, set_manager),
                            GetJoinRelations(right_bindings, set_manager));
    };
  for (auto& filter_op : filter_operators) {
    auto& f_op = filter_op.get();
    if (f_op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
        f_op.type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
      auto& join = downCast<LogicalComparisonJoin>(f_op);
      D_ASSERT(join.expressions.empty());
      switch (join.join_type) {
        case JoinType::SEMI:
        case JoinType::ANTI: {
          column_binding_set_t semantic_left_bindings;
          column_binding_set_t semantic_right_bindings;
          GetColumnBindingsFromOperator(*join.children[0],
                                        semantic_left_bindings);
          GetColumnBindingsFromOperator(*join.children[1],
                                        semantic_right_bindings);
          auto conditions = normalize_conditions(join, semantic_left_bindings,
                                                 semantic_right_bindings);
          auto semantic_sets = get_semantic_sets(
            conditions, semantic_left_bindings, semantic_right_bindings);
          auto left_set = semantic_sets.first;
          auto right_set = semantic_sets.second;
          D_ASSERT(left_set && left_set->count > 0);
          D_ASSERT(right_set && right_set->count == 1);
          auto conjunction_expression =
            std::make_unique<BoundConjunctionExpression>(
              ExpressionType::CONJUNCTION_AND);
          // create a conjunction expression for the semi/anti join.
          // It's possible multiple LHS relations have a condition in
          // this join. Suppose we have ((A ⨝ B) ⋉ C). (example in
          // test_4950.test) If the semi join condition has A.x = C.y AND B.x =
          // C.z then we need to prevent a reordering that looks like ((A ⋉ C) ⨝
          // B)), since all columns from C will be lost after it joins with A,
          // and the condition B.x = C.z will no longer be possible.
          // if we make a conjunction expression and populate the left set and
          // right set with all the relations from the conditions in the
          // conjunction expression, we can prevent invalid reordering.

          // Only comparison copies participate in costing. The operator
          // occurrence owns the complete condition.
          for (auto& cond : conditions) {
            if (cond.IsComparison()) {
              auto comparison = BoundComparisonExpression::Create(
                cond.GetComparisonType(), cond.GetLHS().Copy(),
                cond.GetRHS().Copy());
              conjunction_expression->GetChildrenMutable().push_back(
                std::move(comparison));
            }
          }

          D_ASSERT(!conjunction_expression->GetChildrenMutable().empty());
          auto& full_set = set_manager.Union(*left_set, *right_set);
          auto filter_index = filters_and_bindings.size();
          auto filter_info = std::make_unique<FilterInfo>(
            std::move(conjunction_expression), full_set, filter_index,
            join.join_type);
          filter_info->SetLeftSet(left_set);
          filter_info->SetRightSet(right_set);
          filters_and_bindings.push_back(std::move(filter_info));
          operator_predicates[f_op].push_back(filter_index);
          operator_conditions[f_op] = std::move(conditions);
          break;
        }
        case JoinType::LEFT: {
          auto filter_count_before_left_join = filters_and_bindings.size();
          // For LEFT joins, create one FilterInfo per comparison condition.
          // Each uses the full left/right relation sets from the comparison
          // conditions to preserve join-ordering constraints, but individual
          // column bindings so that the cardinality estimator gets an accurate
          // distinct count for each condition. With all per-condition distinct
          // counts available, GetDenominator can multiply them together for a
          // correct multi-condition LEFT join cardinality estimate.

          // Predicate expression sides are not reliable here: SQL can write a
          // LEFT join condition as rhs_col = lhs_col. Normalize comparison
          // sides so left_set is the preserved side and right_set is the
          // nullable RHS side, without expanding left_set to every relation in
          // the actual left child.
          column_binding_set_t semantic_left_bindings;
          column_binding_set_t semantic_right_bindings;
          GetColumnBindingsFromOperator(*join.children[0],
                                        semantic_left_bindings);
          GetColumnBindingsFromOperator(*join.children[1],
                                        semantic_right_bindings);
          auto conditions = normalize_conditions(join, semantic_left_bindings,
                                                 semantic_right_bindings);
          auto semantic_sets = get_semantic_sets(
            conditions, semantic_left_bindings, semantic_right_bindings);
          auto full_left_set = semantic_sets.first;
          auto full_right_set = semantic_sets.second;
          D_ASSERT(full_left_set && full_left_set->count > 0);
          D_ASSERT(full_right_set && full_right_set->count == 1);
          auto& full_set = set_manager.Union(*full_left_set, *full_right_set);

          for (auto& cond : conditions) {
            if (!cond.IsComparison()) {
              continue;
            }
            auto comparison = BoundComparisonExpression::Create(
              cond.GetComparisonType(), cond.GetLHS().Copy(),
              cond.GetRHS().Copy());

            auto filter_index = filters_and_bindings.size();
            auto filter_info = std::make_unique<FilterInfo>(
              std::move(comparison), full_set, filter_index, join.join_type);
            filter_info->SetLeftSet(full_left_set);
            filter_info->SetRightSet(full_right_set);
            filters_and_bindings.push_back(std::move(filter_info));
            operator_predicates[f_op].push_back(filter_index);
          }

          // Filters above a LEFT join that reference nullable-side bindings
          // must be evaluated after the LEFT join has introduced NULL-extended
          // rows. Pin them to the full LEFT join output, otherwise
          // reconstruction can push null-aware predicates like "lhs IS DISTINCT
          // FROM rhs" below the LEFT join and turn them into inner filters.
          for (idx_t filter_idx = 0; filter_idx < filter_count_before_left_join;
               filter_idx++) {
            PinFilterAfterLeftJoin(*filters_and_bindings[filter_idx],
                                   *full_right_set, full_set, set_manager);
          }
          D_ASSERT(!operator_predicates[f_op].empty());
          operator_conditions[f_op] = std::move(conditions);
          break;
        }
        default: {
          for (auto& cond : join.conditions) {
            operator_conditions[f_op].push_back(cond.Copy());
          }
          // can extract every inner join condition individually.
          for (auto& cond : join.conditions) {
            std::unique_ptr<Expression> expr;
            bool is_residual = false;

            if (cond.IsComparison()) {
              auto comp_type = cond.GetComparisonType();
              expr = BoundComparisonExpression::Create(
                comp_type, cond.GetLHS().Copy(), cond.GetRHS().Copy());
            } else {
              expr = cond.GetJoinExpression().Copy();
              is_residual = true;
            }

            if (is_new_filter(*expr)) {
              irs::containers::FlatHashSet<RelationIndex> bindings;
              ExtractBindings(*expr, bindings);
              auto& set = set_manager.GetJoinRelation(bindings);
              auto filter_info = std::make_unique<FilterInfo>(
                std::move(expr), set, filters_and_bindings.size(),
                join.join_type);
              filter_info->from_residual_predicate = is_residual;
              if (filter_info->filter->IsVolatile()) {
                BindToJoinInputs(*filter_info, join, set_manager);
              }
              filters_and_bindings.push_back(std::move(filter_info));
              operator_predicates[f_op].push_back(filters_and_bindings.size() -
                                                  1);
            }
          }
          break;
        }
      }

    } else {
      // handle filters from logical filters
      for (auto& expression : f_op.expressions) {
        if (is_new_filter(*expression)) {
          irs::containers::FlatHashSet<RelationIndex> bindings;
          ExtractBindings(*expression, bindings);
          if (bindings.empty()) {
            // the filter is on a column that is not in our relational map.
            // (example: limit_rownum) in this case we do not create a
            // FilterInfo for it. (duckdb-internal/#1493)
            continue;
          }
          auto& set = set_manager.GetJoinRelation(bindings);
          auto filter_info = std::make_unique<FilterInfo>(
            expression->Copy(), set, filters_and_bindings.size());
          filter_info->from_logical_filter = true;
          if (ExpressionBarrier::Contains(*expression)) {
            // the barrier must not end up below one of the joins we are
            // reordering
            filter_info->must_remain_filter = true;
            filter_info->must_remain_at_root = true;
          }
          filters_and_bindings.push_back(std::move(filter_info));
        }
      }
    }
  }

  struct ExtractedOperatorSubtree {
    std::reference_wrapper<JoinRelationSet> relations;
    std::vector<std::reference_wrapper<JoinOrderOperator>> operators;
  };
  std::function<ExtractedOperatorSubtree(LogicalOperator&)>
    extract_operator_tree;
  extract_operator_tree =
    [&](LogicalOperator& current) -> ExtractedOperatorSubtree {
    auto relation_entry = operator_relations.find(current);
    if (relation_entry != operator_relations.end()) {
      return {set_manager.GetJoinRelation(relation_entry->second), {}};
    }
    if (current.children.size() == 1) {
      return extract_operator_tree(*current.children[0]);
    }
    if (current.children.size() != 2 ||
        !JoinIsReorderable(current, in_recursive_cte)) {
      throw InternalException(
        "Could not map operator %s into the extracted join-order tree",
        magic_enum::enum_name(current.type));
    }

    auto left = extract_operator_tree(*current.children[0]);
    auto right = extract_operator_tree(*current.children[1]);
    JoinOrderOperatorType operator_type;
    if (current.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
      operator_type = JoinOrderOperatorType::CROSS_PRODUCT;
    } else {
      auto& join = downCast<LogicalComparisonJoin>(current);
      switch (join.join_type) {
        case JoinType::INNER:
          operator_type = JoinOrderOperatorType::INNER;
          break;
        case JoinType::LEFT:
          operator_type = JoinOrderOperatorType::LEFT;
          break;
        case JoinType::SEMI:
          operator_type = JoinOrderOperatorType::SEMI;
          break;
        case JoinType::ANTI:
          operator_type = JoinOrderOperatorType::ANTI;
          break;
        default:
          throw InternalException("Unexpected reorderable join type %s",
                                  magic_enum::enum_name(join.join_type));
      }
    }

    auto predicate_entry = operator_predicates.find(current);
    auto conditions_entry = operator_conditions.find(current);
    std::vector<JoinCondition> conditions;
    if (conditions_entry != operator_conditions.end()) {
      conditions = std::move(conditions_entry->second);
    }
    irs::containers::FlatHashSet<RelationIndex> syntactic_relations;
    for (auto& condition : conditions) {
      if (condition.IsComparison()) {
        ExtractBindings(condition.GetLHS(), syntactic_relations);
        ExtractBindings(condition.GetRHS(), syntactic_relations);
      } else {
        ExtractBindings(condition.GetJoinExpression(), syntactic_relations);
      }
    }
    auto& syntactic_set = set_manager.GetJoinRelation(syntactic_relations);
    std::vector<idx_t> predicate_indices;
    if (predicate_entry != operator_predicates.end()) {
      predicate_indices = predicate_entry->second;
    }
    auto descriptor = std::make_unique<JoinOrderOperator>(
      join_operators.size(), operator_type, left.relations, right.relations,
      syntactic_set, std::move(conditions));
    descriptor->left_operators = left.operators;
    descriptor->right_operators = right.operators;
    descriptor->costing_predicate_indices = std::move(predicate_indices);
    if (current.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
      auto& join = downCast<LogicalComparisonJoin>(current);
      descriptor->selects_outer_rows = join.selects_outer_rows;
      descriptor->looks_up_outer_rows = join.looks_up_outer_rows;
    }
    for (auto predicate_index : descriptor->costing_predicate_indices) {
      filters_and_bindings[predicate_index]->source_operator_index =
        optional_idx(descriptor->index);
    }
    auto& current_operator = *descriptor;
    join_operators.push_back(std::move(descriptor));

    auto subtree_operators = std::move(left.operators);
    subtree_operators.insert(subtree_operators.end(), right.operators.begin(),
                             right.operators.end());
    subtree_operators.push_back(current_operator);
    return {set_manager.Union(left.relations, right.relations),
            std::move(subtree_operators)};
  };
  extract_operator_tree(op);
  return result;
}

// LCOV_EXCL_START

// LCOV_EXCL_STOP

}  // namespace duckdb
