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

#include "server/execution/plan/generator.hpp"

#include <limits>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/aggregate/perfect_hash_aggregate.hpp"
#include "server/execution/aggregate/ungrouped_aggregate.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/command/execute.hpp"
#include "server/execution/cte/cte.hpp"
#include "server/execution/filter/filter.hpp"
#include "server/execution/join/blockwise_nl_join.hpp"
#include "server/execution/join/comparison_join.hpp"
#include "server/execution/plan/column_binding_resolver.hpp"
#include "server/execution/plan/lower_equality_to_ilike.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/execution/verify_vector.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/parser/info/sample_options.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/any_join.hpp"
#include "server/planner/operator/build_index.hpp"
#include "server/planner/operator/column_data_get.hpp"
#include "server/planner/operator/command.hpp"
#include "server/planner/operator/comparison_join.hpp"
#include "server/planner/operator/copy_to_file.hpp"
#include "server/planner/operator/cross_product.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/delete.hpp"
#include "server/planner/operator/dummy_scan.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/execute.hpp"
#include "server/planner/operator/explain.hpp"
#include "server/planner/operator/expression_get.hpp"
#include "server/planner/operator/extension_operator.hpp"
#include "server/planner/operator/fill_table.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/insert.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/lookup_join.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/merge_into.hpp"
#include "server/planner/operator/order.hpp"
#include "server/planner/operator/pivot.hpp"
#include "server/planner/operator/positional_join.hpp"
#include "server/planner/operator/pragma.hpp"
#include "server/planner/operator/prepare.hpp"
#include "server/planner/operator/projection.hpp"
#include "server/planner/operator/recursive_cte.hpp"
#include "server/planner/operator/repeatability.hpp"
#include "server/planner/operator/reset.hpp"
#include "server/planner/operator/sample.hpp"
#include "server/planner/operator/secure_view.hpp"
#include "server/planner/operator/set.hpp"
#include "server/planner/operator/set_operation.hpp"
#include "server/planner/operator/top_n.hpp"
#include "server/planner/operator/trigger.hpp"
#include "server/planner/operator/unnest.hpp"
#include "server/planner/operator/update.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/planner/operator/window.hpp"
#include "server/session/profiler/query_profiler.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

bool CanFail(const Expression& expression) {
  const auto compressed = CMUtils::GetWrappedInput(expression);
  return compressed ? CanFail(*compressed) : expression.CanThrow();
}

struct RowNeeds {
  void Add(const Expression& expression) {
    if (repeats) {
      return;
    }
    const bool fails = CanFail(expression);
    can_fail |= fails;
    repeats |= expression.IsVolatile() || (may_lose_rows && fails);
  }

  void Merge(const RowNeeds& other) {
    repeats |= other.repeats;
    reads_entries |= other.reads_entries;
    may_lose_rows |= other.may_lose_rows;
    can_fail |= other.can_fail;
    limit = std::max(limit, other.limit);
  }

  bool repeats = true;
  bool may_lose_rows = false;
  bool can_fail = false;
  bool reads_entries = false;
  idx_t limit = std::numeric_limits<int64_t>::max();
};

using CTEScanNeeds = reference_map_t<const PhysicalOperator, RowNeeds>;

RowNeeds NeedsOf(const std::vector<std::unique_ptr<Expression>>& aggregates,
                 const GroupLimit& group_limit = {}) {
  RowNeeds needs{.repeats = false};
  for (const auto& expression : aggregates) {
    const auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    needs.repeats |= !aggregate.IgnoresDuplicates();
    needs.reads_entries |=
      !aggregate.IsDistinct() && !aggregate.Function().GathersRows();
  }
  if (group_limit.limit.IsValid()) {
    needs.may_lose_rows = true;
    needs.limit = std::max<idx_t>(group_limit.limit.GetIndex(), 1);
  }
  return needs;
}

void SetDistinctHint(PhysicalTableScan& scan, RowNeeds needs) {
  if (needs.repeats) {
    return;
  }
  bool drops_rows = scan.dynamic_filters != nullptr;
  if (scan.table_filters) {
    for (const auto& entry : *scan.table_filters) {
      const auto& filter =
        *ExpressionFilter::GetExpressionFilter(entry.Filter(), "SkipRepeats")
           .expr;
      drops_rows |= ExpressionFilter::ContainsInternalFunction(
        filter, DynamicFilterScalarFun::NAME);
      needs.Add(filter);
    }
  }
  if (!needs.repeats && !(drops_rows && needs.can_fail)) {
    scan.distinct_hint = {
      .limit = needs.limit,
      .reads_entries = needs.reads_entries,
    };
  }
}

void SetDistinctHints(PhysicalOperator& op, RowNeeds needs,
                      CTEScanNeeds& cte_scans);

void SetDistinctHintsBelow(PhysicalJoin& join, RowNeeds needs,
                           CTEScanNeeds& cte_scans) {
  needs.may_lose_rows = true;
  needs.repeats |= join.join_type == JoinType::SINGLE;
  RowNeeds subquery{.repeats = false, .may_lose_rows = true};
  const auto add = [&](const Expression& expression) {
    needs.Add(expression);
    subquery.Add(expression);
  };
  if (join.type == PhysicalOperatorType::BLOCKWISE_NL_JOIN) {
    add(*downCast<PhysicalBlockwiseNLJoin>(join).condition);
  } else {
    const auto& comparison = downCast<PhysicalComparisonJoin>(join);
    if (comparison.predicate) {
      add(*comparison.predicate);
    }
    for (const auto& condition : comparison.conditions) {
      add(condition.GetLHS());
      add(condition.GetRHS());
    }
  }
  const bool left_is_subquery = join.join_type == JoinType::RIGHT_SEMI ||
                                join.join_type == JoinType::RIGHT_ANTI;
  const bool right_is_subquery = join.join_type == JoinType::SEMI ||
                                 join.join_type == JoinType::ANTI ||
                                 join.join_type == JoinType::MARK;
  SetDistinctHints(join.children[0], left_is_subquery ? subquery : needs,
                   cte_scans);
  SetDistinctHints(join.children[1], right_is_subquery ? subquery : needs,
                   cte_scans);
}

void SetDistinctHints(PhysicalOperator& op, RowNeeds needs,
                      CTEScanNeeds& cte_scans) {
  StackDepth::Check();
  switch (op.type) {
    case PhysicalOperatorType::TABLE_SCAN:
      SetDistinctHint(downCast<PhysicalTableScan>(op), needs);
      return;
    case PhysicalOperatorType::UNGROUPED_AGGREGATE:
      needs = NeedsOf(downCast<PhysicalUngroupedAggregate>(op).aggregates);
      break;
    case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
      const auto& aggregate = downCast<PhysicalPerfectHashAggregate>(op);
      needs = NeedsOf(aggregate.aggregates, aggregate.group_limit);
      break;
    }
    case PhysicalOperatorType::HASH_GROUP_BY: {
      auto& aggregate = downCast<PhysicalHashAggregate>(op);
      aggregate.DropKeys();
      const auto& data = aggregate.grouped_aggregate_data;
      needs = NeedsOf(data.aggregates, data.group_limit);
      break;
    }
    case PhysicalOperatorType::PROJECTION:
      for (const auto& expression :
           downCast<PhysicalProjection>(op).select_list) {
        needs.Add(*expression);
      }
      break;
    case PhysicalOperatorType::FILTER:
      needs.Add(*downCast<PhysicalFilter>(op).expression);
      break;
    case PhysicalOperatorType::UNION:
      break;
    case PhysicalOperatorType::EXECUTE: {
      const auto& execute = downCast<PhysicalExecute>(op);
      if (!execute.prepared->physical_plan) {
        SetDistinctHints(execute.plan, needs, cte_scans);
      }
      return;
    }
    case PhysicalOperatorType::CTE_SCAN:
      D_ASSERT(!cte_scans.contains(op));
      cte_scans.emplace(op, needs);
      return;
    case PhysicalOperatorType::CTE: {
      const auto& cte = downCast<PhysicalCTE>(op);
      SetDistinctHints(op.children[1], needs, cte_scans);
      RowNeeds body{.repeats = cte.cte_body_has_side_effects, .limit = 1};
      for (const PhysicalOperator& scan : cte.cte_scans) {
        body.Merge(cte_scans[scan]);
      }
      SetDistinctHints(op.children[0], body, cte_scans);
      return;
    }
    case PhysicalOperatorType::CROSS_PRODUCT:
      needs.may_lose_rows = true;
      break;
    case PhysicalOperatorType::HASH_JOIN:
    case PhysicalOperatorType::NESTED_LOOP_JOIN:
    case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
    case PhysicalOperatorType::IE_JOIN:
    case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
      SetDistinctHintsBelow(downCast<PhysicalJoin>(op), needs, cte_scans);
      return;
    default:
      needs = {};
  }
  for (auto& child : op.children) {
    SetDistinctHints(child, needs, cte_scans);
  }
}

}  // namespace

void PhysicalPlan::AddSample(SampleOptions& sample) {
  if (sample.DrawsSeed()) {
    samples.emplace_back(sample);
  }
}

void PhysicalPlan::SeedSamples(RandomEngine& random) {
  for (SampleOptions& sample : samples) {
    sample.SetSeed(random.NextRandomInteger());
  }
}

void PhysicalPlan::Include(const PhysicalPlan& other) {
  samples.append_range(other.samples);
  parallel_unsafe |= other.parallel_unsafe;
}

OrderPreservationType PhysicalPlanGenerator::OrderPreservationRecursive(
  PhysicalOperator& op) {
  if (op.IsSource()) {
    return op.SourceOrder();
  }
  const bool is_cte = op.type == PhysicalOperatorType::CTE;
  for (idx_t i = is_cte ? 1 : 0; i < op.children.size(); i++) {
    const auto order = OrderPreservationRecursive(op.children[i]);
    if (order != OrderPreservationType::INSERTION_ORDER) {
      return order;
    }
  }
  return OrderPreservationType::INSERTION_ORDER;
}

bool PhysicalPlanGenerator::PreserveInsertionOrder(ClientContext& context,
                                                   PhysicalOperator& plan) {
  const auto order = OrderPreservationRecursive(plan);
  if (order != OrderPreservationType::INSERTION_ORDER) {
    return order == OrderPreservationType::FIXED_ORDER;
  }
  return Settings::Get<PreserveInsertionOrderSetting>(context);
}

bool PhysicalPlanGenerator::UseBatchIndex(ClientContext& context,
                                          PhysicalOperator& plan) {
  return TaskScheduler::QueryThreads(context) != 1 &&
         plan.AllSourcesSupport(OperatorPartitionInfo::BatchIndex());
}

std::unique_ptr<PhysicalPlan> PhysicalPlanGenerator::Plan(
  std::unique_ptr<LogicalOperator> op) {
  auto& plan = ResolveAndPlan(std::move(op));
  plan.Verify();
  return std::move(physical_plan);
}

PhysicalOperator& PhysicalPlanGenerator::ResolveAndPlan(
  std::unique_ptr<LogicalOperator> op) {
  auto& profiler = QueryProfiler::Get(context);

  // Resolve the types of each operator.
  {
    auto timer = profiler.StartTimer<MetricPhysicalPlannerResolveTypes>();
    op->ResolveOperatorTypes();
  }

  // Resolve the column references.
  {
    auto timer = profiler.StartTimer<MetricPhysicalPlannerColumnBinding>();
    ColumnBindingResolver resolver;
    resolver.VisitOperator(*op);
  }

  // Create the main physical plan.
  {
    auto timer = profiler.StartTimer<MetricPhysicalPlannerCreatePlan>();
    physical_plan = PlanInternal(*op);
  }

  // Return a reference to the root of this plan.
  return physical_plan->Root();
}

std::unique_ptr<PhysicalPlan> PhysicalPlanGenerator::PlanInternal(
  LogicalOperator& op) {
  if (!physical_plan) {
    physical_plan = std::make_unique<PhysicalPlan>(context.memory);
  }
  op.estimated_cardinality = op.EstimateCardinality(context);
  physical_plan->SetRoot(CreatePlan(op));
  physical_plan->Root().estimated_cardinality = op.estimated_cardinality;
  DropUnusedCTEOrders();
  CTEScanNeeds cte_scans;
  SetDistinctHints(physical_plan->Root(), {}, cte_scans);

  const auto debug_verify_vector = ArmedDebugVectorVerification();
  if (debug_verify_vector != DebugVectorVerification::NONE) {
    if (debug_verify_vector != DebugVectorVerification::DICTIONARY_EXPRESSION &&
        debug_verify_vector != DebugVectorVerification::VARIANT_VECTOR &&
        debug_verify_vector != DebugVectorVerification::SHREDDED_VECTOR) {
      physical_plan->SetRoot(
        Make<PhysicalVerifyVector>(physical_plan->Root(), debug_verify_vector));
    }
  }
  return std::move(physical_plan);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalOperator& op) {
  StackDepth::Check();
  const auto repeatable = ClassifyLogicalOperatorRepeatability(op) ==
                          LogicalOperatorRepeatability::REPEATABLE;
  const auto planned_side_effects = subtree_has_side_effects;
  subtree_has_side_effects = op.HasOwnSideEffects();
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_FILTER:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      LogicalOperatorVisitor::EnumerateExpressions(
        op, [](std::unique_ptr<Expression>* expr) {
          LowerEqualityToILike::Rewrite(*expr);
        });
      break;
    default:
      break;
  }
  auto& result = CreatePlanInternal(op);
  if (!repeatable || subtree_has_side_effects) {
    non_repeatable_operators.insert(result);
  }
  subtree_has_side_effects = subtree_has_side_effects || planned_side_effects;
  return result;
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlanInternal(
  LogicalOperator& op) {
  switch (op.type) {
    case LogicalOperatorType::LOGICAL_GET:
      return CreatePlan(downCast<LogicalGet>(op));
    case LogicalOperatorType::LOGICAL_PROJECTION:
      return CreatePlan(downCast<LogicalProjection>(op));
    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
      return CreatePlan(downCast<LogicalEmptyResult>(op));
    case LogicalOperatorType::LOGICAL_FILTER:
      return CreatePlan(downCast<LogicalFilter>(op));
    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
      return CreatePlan(downCast<LogicalAggregate>(op));
    case LogicalOperatorType::LOGICAL_WINDOW:
      return CreatePlan(downCast<LogicalWindow>(op));
    case LogicalOperatorType::LOGICAL_UNNEST:
      return CreatePlan(downCast<LogicalUnnest>(op));
    case LogicalOperatorType::LOGICAL_LIMIT:
      return CreatePlan(downCast<LogicalLimit>(op));
    case LogicalOperatorType::LOGICAL_SAMPLE:
      return CreatePlan(downCast<LogicalSample>(op));
    case LogicalOperatorType::LOGICAL_ORDER_BY:
      return CreatePlan(downCast<LogicalOrder>(op));
    case LogicalOperatorType::LOGICAL_TOP_N:
      return CreatePlan(downCast<LogicalTopN>(op));
    case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
      return CreatePlan(downCast<LogicalCopyToFile>(op));
    case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
      return CreatePlan(downCast<LogicalDummyScan>(op));
    case LogicalOperatorType::LOGICAL_ANY_JOIN:
      return CreatePlan(downCast<LogicalAnyJoin>(op));
    case LogicalOperatorType::LOGICAL_ASOF_JOIN:
    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
      return CreatePlan(downCast<LogicalComparisonJoin>(op));
    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
      return CreatePlan(downCast<LogicalCrossProduct>(op));
    case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
      return CreatePlan(downCast<LogicalPositionalJoin>(op));
    case LogicalOperatorType::LOGICAL_LOOKUP_JOIN:
      return CreatePlan(downCast<LogicalLookupJoin>(op));
    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
      return CreatePlan(downCast<LogicalSetOperation>(op));
    case LogicalOperatorType::LOGICAL_INSERT:
      return CreatePlan(downCast<LogicalInsert>(op));
    case LogicalOperatorType::LOGICAL_DELETE:
      return CreatePlan(downCast<LogicalDelete>(op));
    case LogicalOperatorType::LOGICAL_CHUNK_GET:
      return CreatePlan(downCast<LogicalColumnDataGet>(op));
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
      return CreatePlan(downCast<LogicalExpressionGet>(op));
    case LogicalOperatorType::LOGICAL_UPDATE:
      return CreatePlan(downCast<LogicalUpdate>(op));
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      return CreatePlan(downCast<LogicalMergeInto>(op));
    case LogicalOperatorType::LOGICAL_TRIGGER:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("LogicalTrigger must be rewritten before physical planning"));
    case LogicalOperatorType::LOGICAL_COMMAND:
      return CreatePlan(downCast<LogicalCommand>(op));
    case LogicalOperatorType::LOGICAL_FILL_TABLE:
      return CreatePlan(downCast<LogicalFillTable>(op));
    case LogicalOperatorType::LOGICAL_BUILD_INDEX:
      return CreatePlan(downCast<LogicalBuildIndex>(op));
    case LogicalOperatorType::LOGICAL_EXPLAIN:
      return CreatePlan(downCast<LogicalExplain>(op));
    case LogicalOperatorType::LOGICAL_PREPARE:
      return CreatePlan(downCast<LogicalPrepare>(op));
    case LogicalOperatorType::LOGICAL_EXECUTE:
      return CreatePlan(downCast<LogicalExecute>(op));
    case LogicalOperatorType::LOGICAL_PRAGMA:
      return CreatePlan(downCast<LogicalPragma>(op));
    case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
      return CreatePlan(downCast<LogicalRecursiveCTE>(op));
    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
      return CreatePlan(downCast<LogicalMaterializedCTE>(op));
    case LogicalOperatorType::LOGICAL_CTE_REF:
      return CreatePlan(downCast<LogicalCTERef>(op));
    case LogicalOperatorType::LOGICAL_SET:
      return CreatePlan(downCast<LogicalSet>(op));
    case LogicalOperatorType::LOGICAL_RESET:
      return CreatePlan(downCast<LogicalReset>(op));
    case LogicalOperatorType::LOGICAL_PIVOT:
      return CreatePlan(downCast<LogicalPivot>(op));
    case LogicalOperatorType::LOGICAL_SECURE_VIEW:
      return CreatePlan(downCast<LogicalSecureView>(op));
    case LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR: {
      auto& extension_op = downCast<LogicalExtensionOperator>(op);
      return extension_op.CreatePlan(context, *this);
    }
    case LogicalOperatorType::LOGICAL_JOIN:
    case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
    case LogicalOperatorType::LOGICAL_INVALID: {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unimplemented logical operator type!"));
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Physical plan generator - no plan generated"));
}

}  // namespace duckdb
