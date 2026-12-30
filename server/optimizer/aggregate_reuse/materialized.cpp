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

#include <absl/algorithm/container.h>

#include <span>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/aggregate_reuse.hpp"
#include "server/optimizer/aggregate_reuse/internal.hpp"
#include "server/optimizer/aggregate_rewrite_helper.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

struct RelationEdge {
  TableColumnOrigin left;
  TableColumnOrigin right;
  ExpressionType comparison;
};

struct RelationGraph {
  std::vector<std::reference_wrapper<LogicalGet>> sources;
  std::vector<RelationEdge> edges;
};

static optional_ptr<LogicalGet> FindSource(
  const RelationGraph& graph, const sdb::catalog::TableDefinition* table) {
  for (auto& source : graph.sources) {
    if (source.get().GetTable() == table) {
      return source.get();
    }
  }
  return nullptr;
}

static std::optional<TableColumnOrigin> FindBindingOrigin(
  LogicalOperator& op, const ColumnBinding& binding) {
  const auto index = ColumnBinding::IndexOf(op.GetColumnBindings(), binding);
  if (index.IsValid()) {
    auto result = GetTableColumnOrigin(op, index.GetIndex(), true);
    if (result) {
      return result;
    }
  }
  for (auto& child : op.children) {
    auto result = FindBindingOrigin(*child, binding);
    if (result) {
      return result;
    }
  }
  return std::nullopt;
}

static bool SameEdge(const RelationEdge& left, const RelationEdge& right) {
  if (left.comparison != right.comparison) {
    return false;
  }
  return (SameOrigin(left.left, right.left) &&
          SameOrigin(left.right, right.right)) ||
         (SameOrigin(left.left, right.right) &&
          SameOrigin(left.right, right.left));
}

static bool CollectInnerGraph(LogicalOperator& op,
                              optional_ptr<LogicalComparisonJoin> domain_semi,
                              RelationGraph& graph) {
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(op);
    if (projection.children.size() != 1) {
      return false;
    }
    for (auto& expression : projection.expressions) {
      if (expression->IsVolatile()) {
        return false;
      }
    }
    return CollectInnerGraph(*projection.children[0], domain_semi, graph);
  }
  if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
    auto& filter = downCast<LogicalFilter>(op);
    if (filter.children.size() != 1) {
      return false;
    }
    for (auto& expression : filter.expressions) {
      if (expression->IsVolatile()) {
        return false;
      }
    }
    return filter.expressions.empty() &&
           CollectInnerGraph(*filter.children[0], domain_semi, graph);
  }
  if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    auto& join = downCast<LogicalComparisonJoin>(op);
    if (join.HasProjectionMap() || join.HasArbitraryConditions() ||
        join.children.size() != 2) {
      return false;
    }
    if (domain_semi && &join == domain_semi.get()) {
      const auto core_child =
        join.join_type == JoinType::RIGHT_SEMI ? idx_t(1) : idx_t(0);
      return CollectInnerGraph(*join.children[core_child], domain_semi, graph);
    }
    if (join.join_type != JoinType::INNER) {
      return false;
    }
    for (auto& condition : join.conditions) {
      if (!condition.IsComparison() ||
          condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
        return false;
      }
      auto left =
        GetTableColumnOrigin(*join.children[0], condition.GetLHS(), true);
      auto right =
        GetTableColumnOrigin(*join.children[1], condition.GetRHS(), true);
      if (!left || !right) {
        return false;
      }
      graph.edges.push_back({*left, *right, condition.GetComparisonType()});
    }
    return CollectInnerGraph(*join.children[0], domain_semi, graph) &&
           CollectInnerGraph(*join.children[1], domain_semi, graph);
  }
  if (op.type != LogicalOperatorType::LOGICAL_GET) {
    return false;
  }
  auto& get = downCast<LogicalGet>(op);
  auto table = get.GetTable();
  if (!table || !get.children.empty() || FindSource(graph, table)) {
    return false;
  }
  graph.sources.emplace_back(get);
  return true;
}

static optional_ptr<LogicalCTERef> GetDomainCTERef(LogicalOperator& op) {
  std::reference_wrapper<LogicalOperator> current(op);
  while (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION &&
         current.get().children.size() == 1) {
    auto& projection = downCast<LogicalProjection>(current.get());
    for (auto& expression : projection.expressions) {
      if (expression->IsVolatile()) {
        return nullptr;
      }
    }
    current = *projection.children[0];
  }
  return current.get().type == LogicalOperatorType::LOGICAL_CTE_REF
           ? downCast<LogicalCTERef>(current.get())
           : optional_ptr<LogicalCTERef>();
}

static optional_idx TraceDomainOutput(LogicalOperator& op, idx_t output_idx,
                                      TableIndex cte_index) {
  if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
    auto& ref = downCast<LogicalCTERef>(op);
    return ref.cte_index == cte_index ? optional_idx(output_idx)
                                      : optional_idx();
  }
  if (op.children.size() != 1) {
    return optional_idx();
  }
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(op);
    if (output_idx >= projection.expressions.size()) {
      return optional_idx();
    }
    auto child_idx = GetInvertibleReferenceIndex(
      *projection.expressions[output_idx], *op.children[0]);
    return child_idx.IsValid()
             ? TraceDomainOutput(*op.children[0], child_idx.GetIndex(),
                                 cte_index)
             : optional_idx();
  }
  if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    auto& aggregate = downCast<LogicalAggregate>(op);
    if (output_idx >= aggregate.groups.size()) {
      return optional_idx();
    }
    auto child_idx = GetInvertibleReferenceIndex(*aggregate.groups[output_idx],
                                                 *op.children[0]);
    return child_idx.IsValid()
             ? TraceDomainOutput(*op.children[0], child_idx.GetIndex(),
                                 cte_index)
             : optional_idx();
  }
  return optional_idx();
}

struct DomainSemiInfo {
  std::reference_wrapper<LogicalComparisonJoin> join;
  std::reference_wrapper<LogicalCTERef> cte_ref;
  std::vector<TableColumnOrigin> core_keys;
  std::vector<idx_t> cte_columns;
};

static std::optional<DomainSemiInfo> FindDomainSemi(LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION ||
      op.type == LogicalOperatorType::LOGICAL_FILTER) {
    return op.children.size() == 1 ? FindDomainSemi(*op.children[0])
                                   : std::nullopt;
  }
  if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
    return std::nullopt;
  }
  auto& join = downCast<LogicalComparisonJoin>(op);
  if (join.join_type == JoinType::INNER) {
    auto left = FindDomainSemi(*join.children[0]);
    auto right = FindDomainSemi(*join.children[1]);
    return left && !right ? left : right && !left ? right : std::nullopt;
  }
  if ((join.join_type != JoinType::SEMI &&
       join.join_type != JoinType::RIGHT_SEMI) ||
      join.HasProjectionMap() || join.HasArbitraryConditions() ||
      join.conditions.empty()) {
    return std::nullopt;
  }
  const auto core_child =
    join.join_type == JoinType::RIGHT_SEMI ? idx_t(1) : idx_t(0);
  const auto domain_child = 1 - core_child;
  auto grouped = FindUnaryAggregate(*join.children[domain_child]);
  optional_ptr<LogicalOperator> domain_input;
  if (grouped) {
    if (!grouped->expressions.empty() ||
        grouped->groups.size() != join.conditions.size() ||
        grouped->children.size() != 1 || grouped->grouping_sets.size() > 1 ||
        !grouped->grouping_functions.empty()) {
      return std::nullopt;
    }
    domain_input = grouped->children[0].get();
  } else {
    domain_input = join.children[domain_child].get();
  }
  auto cte_ref = GetDomainCTERef(*domain_input);
  if (!cte_ref) {
    return std::nullopt;
  }
  DomainSemiInfo result{join, *cte_ref, {}, {}};
  for (auto& condition : join.conditions) {
    if (!condition.IsComparison() ||
        condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
      return std::nullopt;
    }
    auto& core_expression =
      core_child == 0 ? condition.GetLHS() : condition.GetRHS();
    auto& domain_expression =
      domain_child == 0 ? condition.GetLHS() : condition.GetRHS();
    auto core_key =
      GetTableColumnOrigin(*join.children[core_child], core_expression, true);
    auto domain_idx =
      GetDirectReferenceIndex(domain_expression, *join.children[domain_child]);
    if (!core_key || !domain_idx.IsValid()) {
      return std::nullopt;
    }
    auto cte_col = TraceDomainOutput(*join.children[domain_child],
                                     domain_idx.GetIndex(), cte_ref->cte_index);
    if (!cte_col.IsValid()) {
      return std::nullopt;
    }
    result.core_keys.push_back(*core_key);
    result.cte_columns.push_back(cte_col.GetIndex());
  }
  return result;
}

static optional_ptr<const TableFilter> FindSourceFilter(
  LogicalGet& get, const ColumnIndex& column) {
  for (auto& entry : get.table_filters) {
    if (get.GetColumnIndex(entry.GetIndex()) == column) {
      return entry.Filter();
    }
  }
  return nullptr;
}

static bool SameSourceFilter(const TableFilter& left,
                             const TableFilter& right) {
  if (left.filter_type != TableFilterType::EXPRESSION_FILTER ||
      right.filter_type != TableFilterType::EXPRESSION_FILTER) {
    return false;
  }
  return Expression::Equals(*downCast<ExpressionFilter>(left).expr,
                            *downCast<ExpressionFilter>(right).expr);
}

static bool IsDomainCorrelationFilter(
  const TableFilter& filter, const TableColumnOrigin& subject,
  LogicalOperator& producer, const std::vector<TableColumnOrigin>& core_keys,
  const std::vector<TableColumnOrigin>& domain_keys) {
  if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
    return false;
  }
  auto& expression = *downCast<ExpressionFilter>(filter).expr;
  if (expression.GetExpressionType() !=
        ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
      expression.IsVolatile()) {
    return false;
  }
  std::vector<std::reference_wrapper<const Expression>> children;
  ExpressionIterator::EnumerateChildren(
    expression, [&](const Expression& child) { children.emplace_back(child); });
  if (children.size() == 2 &&
      Expression::Equals(children[0].get(), children[1].get())) {
    return true;
  }
  if (children.size() == 2 &&
      children[0].get().GetExpressionClass() == ExpressionClass::BOUND_REF &&
      children[1].get().GetExpressionClass() == ExpressionClass::BOUND_REF &&
      downCast<BoundReferenceExpression>(children[0].get()).Index() ==
        downCast<BoundReferenceExpression>(children[1].get()).Index()) {
    return true;
  }
  std::optional<ColumnBinding> external_binding;
  idx_t reference_count = 0;
  ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
    expression, [&](const BoundColumnRefExpression& ref) {
      external_binding = ref.Binding();
      reference_count++;
    });
  if (reference_count != 1 || !external_binding) {
    return false;
  }
  auto external = FindBindingOrigin(producer, *external_binding);
  if (!external) {
    return false;
  }
  for (idx_t idx = 0; idx < domain_keys.size(); idx++) {
    if (SameOrigin(subject, core_keys[idx]) &&
        SameOrigin(*external, domain_keys[idx])) {
      return true;
    }
  }
  return false;
}

static bool SourceFiltersMatch(
  const RelationGraph& core, const RelationGraph& producer,
  LogicalOperator& producer_op, const std::vector<TableColumnOrigin>& core_keys,
  const std::vector<TableColumnOrigin>& domain_keys) {
  for (auto& core_source_ref : core.sources) {
    auto& core_source = core_source_ref.get();
    auto table = core_source.GetTable();
    auto producer_source =
      table ? FindSource(producer, table) : optional_ptr<LogicalGet>();
    if (!producer_source) {
      return false;
    }
    for (auto& entry : producer_source->table_filters) {
      auto column = producer_source->GetColumnIndex(entry.GetIndex());
      auto core_filter = FindSourceFilter(core_source, column);
      if (!core_filter || !SameSourceFilter(*core_filter, entry.Filter())) {
        return false;
      }
    }
    for (auto& entry : core_source.table_filters) {
      auto column = core_source.GetColumnIndex(entry.GetIndex());
      auto producer_filter = FindSourceFilter(*producer_source, column);
      if (producer_filter &&
          SameSourceFilter(entry.Filter(), *producer_filter)) {
        continue;
      }
      TableColumnOrigin subject{table, column};
      bool is_core_key = absl::c_any_of(
        core_keys,
        [&](const TableColumnOrigin& key) { return SameOrigin(subject, key); });
      if (!is_core_key ||
          !IsDomainCorrelationFilter(entry.Filter(), subject, producer_op,
                                     core_keys, domain_keys)) {
        return false;
      }
    }
  }
  return true;
}

static optional_idx FindProducerOutput(LogicalOperator& producer,
                                       std::span<const LogicalType> outputs,
                                       const TableColumnOrigin& origin,
                                       const LogicalType& wanted) {
  optional_idx found;
  for (idx_t idx = 0; idx < outputs.size(); idx++) {
    const auto candidate = GetTableColumnOrigin(producer, idx, true);
    if (!candidate || !SameOrigin(*candidate, origin)) {
      continue;
    }
    if (outputs[idx] == wanted) {
      return idx;
    }
    if (!found.IsValid()) {
      found = idx;
    }
  }
  return found;
}

static std::unique_ptr<Expression> RewriteToCTE(
  ClientContext& context, const Expression& expression, LogicalOperator& scope,
  LogicalOperator& producer, LogicalCTERef& cte_ref,
  const std::vector<std::pair<TableColumnOrigin, TableColumnOrigin>>& key_map,
  bool& success) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ||
      expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    auto output_idx = GetDirectReferenceIndex(expression, scope);
    if (!output_idx.IsValid()) {
      success = false;
      return nullptr;
    }
    if (scope.type == LogicalOperatorType::LOGICAL_PROJECTION) {
      auto& projection = downCast<LogicalProjection>(scope);
      if (projection.children.size() != 1 ||
          output_idx.GetIndex() >= projection.expressions.size()) {
        success = false;
        return nullptr;
      }
      return RewriteToCTE(
        context, *projection.expressions[output_idx.GetIndex()],
        *projection.children[0], producer, cte_ref, key_map, success);
    }
    auto origin = GetTableColumnOrigin(scope, output_idx.GetIndex(), true);
    if (!origin) {
      success = false;
      return nullptr;
    }
    for (auto& entry : key_map) {
      if (SameOrigin(*origin, entry.first)) {
        origin = entry.second;
        break;
      }
    }
    const auto& type = expression.GetReturnType();
    const auto producer_idx =
      FindProducerOutput(producer, cte_ref.types, *origin, type);
    if (!producer_idx.IsValid()) {
      success = false;
      return nullptr;
    }
    return BoundCastExpression::AddCastToType(
      context,
      std::make_unique<BoundColumnRefExpression>(
        cte_ref.types[producer_idx.GetIndex()],
        ColumnBinding(cte_ref.table_index,
                      ProjectionIndex(producer_idx.GetIndex()))),
      type);
  }
  auto result = expression.Copy();
  ExpressionIterator::EnumerateChildren(
    *result, [&](std::unique_ptr<Expression>& child) {
      if (success) {
        child = RewriteToCTE(context, *child, scope, producer, cte_ref, key_map,
                             success);
      }
    });
  return success ? std::move(result) : nullptr;
}

bool AggregateReuseOptimizer::TryReuseMaterializedAggregate(
  std::unique_ptr<LogicalOperator>& op) {
  if (op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return false;
  }
  auto& aggregate = downCast<LogicalAggregate>(*op);
  if (aggregate.children.size() != 1 || aggregate.expressions.empty() ||
      !HasCompleteGrouping(aggregate)) {
    return false;
  }
  for (auto& group : aggregate.groups) {
    if (group->IsVolatile()) {
      return false;
    }
  }
  for (auto& expression : aggregate.expressions) {
    if (expression->IsVolatile() ||
        expression->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
      return false;
    }
    auto& bound_aggregate = downCast<BoundAggregateExpression>(*expression);
    if (!bound_aggregate.IsDistinct() &&
        bound_aggregate.Function().GetDistinctDependent() !=
          AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT) {
      return false;
    }
  }

  auto domain = FindDomainSemi(*aggregate.children[0]);
  if (!domain || domain->core_keys.size() != aggregate.groups.size()) {
    return false;
  }
  auto cte_entry = cte_definitions.find(domain->cte_ref.get().cte_index.index);
  if (cte_entry == cte_definitions.end()) {
    return false;
  }
  auto& cte = cte_entry->second.get();
  if (cte.children.size() != 2 ||
      cte.children[0]->types.size() < cte.column_count) {
    return false;
  }
  auto& producer_op = *cte.children[0];

  RelationGraph core_graph;
  RelationGraph producer_graph;
  auto core_ok =
    CollectInnerGraph(*aggregate.children[0], domain->join.get(), core_graph);
  auto producer_ok = CollectInnerGraph(producer_op, nullptr, producer_graph);
  if (!core_ok || !producer_ok || core_graph.sources.empty() ||
      producer_graph.sources.size() != core_graph.sources.size() + 1) {
    return false;
  }
  for (auto& source : core_graph.sources) {
    auto table = source.get().GetTable();
    if (!table || !FindSource(producer_graph, table)) {
      return false;
    }
  }
  optional_ptr<LogicalGet> extra_source;
  for (auto& source : producer_graph.sources) {
    auto table = source.get().GetTable();
    if (table && !FindSource(core_graph, table)) {
      extra_source = source.get();
    }
  }
  if (!extra_source || !extra_source->GetTable()) {
    return false;
  }

  std::vector<bool> matched_core_edges(core_graph.edges.size(), false);
  std::vector<RelationEdge> cross_edges;
  for (auto& edge : producer_graph.edges) {
    const bool left_core = FindSource(core_graph, edge.left.table);
    const bool right_core = FindSource(core_graph, edge.right.table);
    if (left_core && right_core) {
      bool matched = false;
      for (idx_t idx = 0; idx < core_graph.edges.size(); idx++) {
        if (!matched_core_edges[idx] && SameEdge(edge, core_graph.edges[idx])) {
          matched_core_edges[idx] = true;
          matched = true;
          break;
        }
      }
      if (!matched) {
        return false;
      }
    } else if (left_core != right_core) {
      cross_edges.push_back(edge);
    } else {
      return false;
    }
  }
  if (absl::c_linear_search(matched_core_edges, false) ||
      cross_edges.size() != domain->core_keys.size()) {
    return false;
  }

  std::vector<TableColumnOrigin> domain_keys;
  std::vector<std::pair<TableColumnOrigin, TableColumnOrigin>> key_map;
  std::vector<bool> matched_cross_edges(cross_edges.size(), false);
  for (idx_t key_idx = 0; key_idx < domain->core_keys.size(); key_idx++) {
    if (domain->cte_columns[key_idx] >=
        producer_op.GetColumnBindings().size()) {
      return false;
    }
    auto domain_key =
      GetTableColumnOrigin(producer_op, domain->cte_columns[key_idx], true);
    auto group_key = GetTableColumnOrigin(*aggregate.children[0],
                                          *aggregate.groups[key_idx], true);
    if (!domain_key || !group_key ||
        !SameOrigin(*group_key, domain->core_keys[key_idx]) ||
        domain_key->table != extra_source->GetTable()) {
      return false;
    }
    bool matched_cross = false;
    for (idx_t edge_idx = 0; edge_idx < cross_edges.size(); edge_idx++) {
      if (matched_cross_edges[edge_idx]) {
        continue;
      }
      auto& edge = cross_edges[edge_idx];
      if ((SameOrigin(edge.left, domain->core_keys[key_idx]) &&
           SameOrigin(edge.right, *domain_key)) ||
          (SameOrigin(edge.right, domain->core_keys[key_idx]) &&
           SameOrigin(edge.left, *domain_key))) {
        matched_cross = true;
        matched_cross_edges[edge_idx] = true;
        break;
      }
    }
    if (!matched_cross) {
      return false;
    }
    domain_keys.push_back(*domain_key);
    key_map.emplace_back(domain->core_keys[key_idx], *domain_key);
  }
  auto filters_match = SourceFiltersMatch(
    core_graph, producer_graph, producer_op, domain->core_keys, domain_keys);
  if (!filters_match) {
    return false;
  }

  auto cte_ref_index = optimizer.binder.GenerateTableIndex();
  auto names = AggregateRewriteHelper::GenerateColumnNames("__aggregate_reuse",
                                                           cte.column_count);
  std::vector<LogicalType> types(
    producer_op.types.begin(),
    producer_op.types.begin() +
      NumericCast<std::vector<LogicalType>::difference_type>(cte.column_count));
  auto replacement = std::make_unique<LogicalCTERef>(
    cte_ref_index, cte.table_index, std::move(types), std::move(names));
  replacement->estimated_cardinality = producer_op.estimated_cardinality;
  replacement->has_estimated_cardinality =
    producer_op.has_estimated_cardinality;
  replacement->ResolveOperatorTypes();
  bool success = true;
  std::vector<std::unique_ptr<Expression>> groups;
  std::vector<std::unique_ptr<Expression>> expressions;
  for (auto& group : aggregate.groups) {
    groups.push_back(RewriteToCTE(optimizer.context, *group,
                                  *aggregate.children[0], producer_op,
                                  *replacement, key_map, success));
  }
  for (auto& expression : aggregate.expressions) {
    expressions.push_back(RewriteToCTE(optimizer.context, *expression,
                                       *aggregate.children[0], producer_op,
                                       *replacement, key_map, success));
  }
  if (!success) {
    return false;
  }
  aggregate.groups = std::move(groups);
  aggregate.expressions = std::move(expressions);
  aggregate.children[0] = std::move(replacement);
  aggregate.ResolveOperatorTypes();
  return true;
}

}  // namespace duckdb
