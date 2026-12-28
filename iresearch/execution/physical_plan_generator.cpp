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

#include "iresearch/common/random_engine.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/execution/operator/helper/physical_verify_vector.hpp"
#include "iresearch/function/scalar/lower_equality_to_ilike.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/logical_operator_repeatability.hpp"
#include "iresearch/planner/logical_operator_visitor.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_extension_operator.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void PhysicalPlan::AddSample(SampleOptions& sample) {
  if (sample.DrawsSeed()) {
    samples.push_back(sample);
  }
}

void PhysicalPlan::AddSamplesOf(const PhysicalPlan& other) {
  samples.insert(samples.end(), other.samples.begin(), other.samples.end());
}

void PhysicalPlan::SeedSamples(RandomEngine& random) {
  for (SampleOptions& sample : samples) {
    sample.SetSeed(random.NextRandomInteger());
  }
}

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
    physical_plan = std::make_unique<PhysicalPlan>(context.memory);
  }
  op.estimated_cardinality = op.EstimateCardinality(context);
  physical_plan->SetRoot(CreatePlan(op));
  physical_plan->Root().estimated_cardinality = op.estimated_cardinality;
  DropUnusedCTEOrders();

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

}  // namespace duckdb
