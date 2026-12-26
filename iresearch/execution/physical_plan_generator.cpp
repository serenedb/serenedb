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

#include "iresearch/execution/physical_plan_generator.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/execution/operator/filter/physical_filter.hpp"
#include "iresearch/execution/operator/helper/physical_verify_vector.hpp"
#include "iresearch/execution/operator/join/physical_blockwise_nl_join.hpp"
#include "iresearch/execution/operator/join/physical_comparison_join.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/function/scalar/compressed_materialization_utils.hpp"
#include "iresearch/function/scalar/lower_equality_to_ilike.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/logical_operator_repeatability.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_extension_operator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalPlanGenerator::PhysicalPlanGenerator(ClientContext& context)
  : context(context) {}

PhysicalPlanGenerator::~PhysicalPlanGenerator() = default;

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

bool PhysicalPlanGenerator::PreserveInsertionOrder(PhysicalOperator& plan) {
  return PreserveInsertionOrder(context, plan);
}

bool PhysicalPlanGenerator::UseBatchIndex(ClientContext& context,
                                          PhysicalOperator& plan) {
  return TaskScheduler::QueryThreads(context) != 1 &&
         plan.AllSourcesSupport(OperatorPartitionInfo::BatchIndex());
}

bool PhysicalPlanGenerator::UseBatchIndex(PhysicalOperator& plan) {
  return UseBatchIndex(context, plan);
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
    physical_plan = std::make_unique<PhysicalPlan>(Allocator::Get(context));
  }
  op.estimated_cardinality = op.EstimateCardinality(context);
  physical_plan->SetRoot(CreatePlan(op));
  physical_plan->Root().estimated_cardinality = op.estimated_cardinality;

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
    case LogicalOperatorType::LOGICAL_DELIM_JOIN:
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
    case LogicalOperatorType::LOGICAL_DELIM_JOIN:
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
    case LogicalOperatorType::LOGICAL_DELIM_GET:
      return CreatePlan(downCast<LogicalDelimGet>(op));
    case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
      return CreatePlan(downCast<LogicalExpressionGet>(op));
    case LogicalOperatorType::LOGICAL_UPDATE:
      return CreatePlan(downCast<LogicalUpdate>(op));
    case LogicalOperatorType::LOGICAL_MERGE_INTO:
      return CreatePlan(downCast<LogicalMergeInto>(op));
    case LogicalOperatorType::LOGICAL_TRIGGER:
      throw InternalException(
        "LogicalTrigger must be rewritten before physical planning");
    case LogicalOperatorType::LOGICAL_COMMAND:
      return CreatePlan(downCast<LogicalCommand>(op));
    case LogicalOperatorType::LOGICAL_FILL_TABLE:
      return CreatePlan(downCast<LogicalFillTable>(op));
    case LogicalOperatorType::LOGICAL_BUILD_INDEX:
      return CreatePlan(downCast<LogicalBuildIndex>(op));
    case LogicalOperatorType::LOGICAL_EXPLAIN:
      return CreatePlan(downCast<LogicalExplain>(op));
    case LogicalOperatorType::LOGICAL_DISTINCT:
      return CreatePlan(downCast<LogicalDistinct>(op));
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
      throw NotImplementedException("Unimplemented logical operator type!");
    }
  }
  throw InternalException("Physical plan generator - no plan generated");
}

static bool CanFail(const Expression& expression) {
  const auto compressed = CMUtils::GetWrappedInput(expression);
  return compressed ? CanFail(*compressed) : expression.CanThrow();
}

void PhysicalPlanGenerator::SkipRepeats(PhysicalOperator& input,
                                        optional_idx limit, bool drops_rows,
                                        bool below_join, bool can_fail) {
  StackDepth::Check();
  bool needs_every_row = false;
  const auto look_at = [&](const Expression& expression) {
    const bool fails = CanFail(expression);
    can_fail |= fails;
    needs_every_row |= expression.IsVolatile() || (below_join && fails);
  };
  switch (input.type) {
    case PhysicalOperatorType::TABLE_SCAN: {
      auto& scan = downCast<PhysicalTableScan>(input);
      drops_rows = drops_rows || limit.IsValid() || scan.dynamic_filters;
      if (scan.table_filters) {
        for (const auto& entry : *scan.table_filters) {
          const auto& filter = *ExpressionFilter::GetExpressionFilter(
                                  entry.Filter(), "SkipRepeats")
                                  .expr;
          drops_rows |= ExpressionFilter::ContainsInternalFunction(
            filter, DynamicFilterScalarFun::NAME);
          look_at(filter);
        }
      }
      scan.repeats_matter = needs_every_row || (drops_rows && can_fail);
      scan.distinct_limit = limit;
      return;
    }
    case PhysicalOperatorType::PROJECTION:
      absl::c_for_each(downCast<PhysicalProjection>(input).select_list,
                       [&](const auto& expression) { look_at(*expression); });
      break;
    case PhysicalOperatorType::FILTER:
      look_at(*downCast<PhysicalFilter>(input).expression);
      break;
    case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
      below_join = true;
      look_at(*downCast<PhysicalBlockwiseNLJoin>(input).condition);
      break;
    case PhysicalOperatorType::HASH_JOIN:
    case PhysicalOperatorType::NESTED_LOOP_JOIN:
    case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
    case PhysicalOperatorType::IE_JOIN: {
      const auto& join = downCast<PhysicalComparisonJoin>(input);
      below_join = true;
      needs_every_row = join.join_type == JoinType::SINGLE;
      if (join.predicate) {
        look_at(*join.predicate);
      }
      for (const auto& condition : join.conditions) {
        look_at(condition.GetLHS());
        look_at(condition.GetRHS());
      }
      break;
    }
    case PhysicalOperatorType::CROSS_PRODUCT:
      below_join = true;
      break;
    case PhysicalOperatorType::UNION:
      break;
    default:
      return;
  }
  if (needs_every_row) {
    return;
  }
  for (auto& child : input.children) {
    SkipRepeats(child, limit, drops_rows, below_join, can_fail);
  }
}

void PhysicalPlanGenerator::SkipRepeats(
  PhysicalOperator& input,
  const std::vector<std::unique_ptr<Expression>>& aggregates) {
  if (absl::c_all_of(
        aggregates, [](const std::unique_ptr<Expression>& expression) {
          const auto& aggregate =
            downCast<BoundAggregateExpression>(*expression);
          const auto& function = aggregate.Function();
          return aggregate.IsDistinct() ||
                 (function.GetDistinctDependent() ==
                    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT &&
                  function.GetOrderDependent() ==
                    AggregateOrderDependent::NOT_ORDER_DEPENDENT);
        })) {
    SkipRepeats(input);
  }
}

void PhysicalPlanGenerator::SkipRepeats(PhysicalOperator& left,
                                        PhysicalOperator& right,
                                        const LogicalJoin& join) {
  bool needs_every_row = false;
  LogicalOperatorVisitor::EnumerateExpressions(
    join, [&](const std::unique_ptr<Expression>* expression) {
      needs_every_row |= (*expression)->IsVolatile() || CanFail(**expression);
    });
  if (needs_every_row) {
    return;
  }
  switch (join.join_type) {
    case JoinType::SEMI:
    case JoinType::ANTI:
    case JoinType::MARK:
      SkipRepeats(right, {}, true);
      break;
    case JoinType::RIGHT_SEMI:
    case JoinType::RIGHT_ANTI:
      SkipRepeats(left, {}, true);
      break;
    default:
      break;
  }
}

}  // namespace duckdb
