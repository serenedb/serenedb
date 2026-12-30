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

#include "server/planner/operator/aggregate.hpp"

#include <absl/algorithm/container.h>

#include <functional>
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/aggregate/partitioned_aggregate.hpp"
#include "server/execution/aggregate/perfect_hash_aggregate.hpp"
#include "server/execution/aggregate/perfect_hash_budget.hpp"
#include "server/execution/aggregate/ungrouped_aggregate.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/binder.hpp"
#include "server/function/partition_stats.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/parser/expression_map.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

template<typename T>
hugeint_t GetRangeHugeint(const BaseStatistics& nstats) {
  return Hugeint::Convert(NumericStats::GetMax<T>(nstats)) -
         Hugeint::Convert(NumericStats::GetMin<T>(nstats));
}

static void AddReads(std::vector<GroupRead>& reads,
                     const Expression& expression, const GroupRead read) {
  ExpressionIterator::VisitExpression<BoundReferenceExpression>(
    expression, [&](const BoundReferenceExpression& column) {
      reads[column.Index()] = std::max(reads[column.Index()], read);
    });
}

static void SetGroupReads(PhysicalOperator& input, const LogicalAggregate& op) {
  auto& source = PhysicalProjection::InputOf(input);
  if (source.type != PhysicalOperatorType::HASH_GROUP_BY) {
    return;
  }
  auto& data = downCast<PhysicalHashAggregate>(source).grouped_aggregate_data;
  if (data.group_limit.limit.IsValid()) {
    return;
  }
  std::vector<GroupRead> reads(input.GetTypes().size());
  for (const auto& group : op.groups) {
    AddReads(reads, *group, GroupRead::VALUES);
  }
  for (const auto& expression : op.expressions) {
    const auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    const auto counts = aggregate.Function().GetName() == CountFun::Name &&
                        !aggregate.IsDistinct() && !aggregate.GetFilter();
    AddReads(reads, aggregate,
             counts ? GroupRead::VALIDITY : GroupRead::VALUES);
  }
  for (std::reference_wrapper<PhysicalOperator> node = input;
       node.get().type == PhysicalOperatorType::PROJECTION;) {
    const auto& select_list =
      downCast<PhysicalProjection>(node.get()).select_list;
    node = node.get().children[0];
    std::vector<GroupRead> child_reads(node.get().GetTypes().size());
    for (idx_t i = 0; i < select_list.size(); i++) {
      const auto& expression = *select_list[i];
      const auto compressed = CMUtils::GetWrappedInput(expression);
      const auto passes =
        (compressed ? *compressed : expression).GetExpressionType() ==
        ExpressionType::BOUND_REF;
      AddReads(child_reads, expression, passes ? reads[i] : GroupRead::VALUES);
    }
    reads = std::move(child_reads);
  }
  reads.resize(data.GroupCount());
  data.group_reads = std::move(reads);
}

static bool CanUsePartitionedAggregate(
  ClientContext& context, LogicalAggregate& op, PhysicalOperator& child,
  std::vector<column_t>& partition_columns) {
  if (op.grouping_sets.size() > 1 || !op.grouping_functions.empty()) {
    return false;
  }
  for (auto& expression : op.expressions) {
    auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    if (aggregate.IsDistinct()) {
      // distinct aggregates are not supported in partitioned hash aggregates
      return false;
    }
  }

  return PhysicalPlanGenerator::HasSingleValuePartitions(
    context, op.groups, child, partition_columns);
}

bool PhysicalPlanGenerator::HasSingleValuePartitions(
  ClientContext& context,
  std::span<const std::unique_ptr<Expression>> partitions,
  PhysicalOperator& child, std::vector<column_t>& partition_columns) {
  // check if the source is partitioned by the aggregate columns
  // figure out the columns we are grouping by
  for (auto& group_expr : partitions) {
    // only support bound reference here
    if (group_expr->GetExpressionType() != ExpressionType::BOUND_REF) {
      return false;
    }
    auto& ref = downCast<BoundReferenceExpression>(*group_expr);
    partition_columns.push_back(ref.Index());
  }
  // traverse the children of the aggregate to find the source operator
  std::reference_wrapper<PhysicalOperator> child_ref(child);
  while (child_ref.get().type != PhysicalOperatorType::TABLE_SCAN) {
    auto& child_op = child_ref.get();
    switch (child_op.type) {
      case PhysicalOperatorType::PROJECTION: {
        // recompute partition columns
        auto& projection = downCast<PhysicalProjection>(child_op);
        std::vector<column_t> new_columns;
        for (auto& partition_col : partition_columns) {
          // we only support bound reference here
          auto& expr = projection.select_list[partition_col];
          if (expr->GetExpressionType() != ExpressionType::BOUND_REF) {
            return false;
          }
          auto& ref = downCast<BoundReferenceExpression>(*expr);
          new_columns.push_back(ref.Index());
        }
        // continue into child node with new columns
        partition_columns = std::move(new_columns);
        child_ref = child_op.children[0];
        break;
      }
      case PhysicalOperatorType::FILTER:
        // continue into child operators
        child_ref = child_op.children[0];
        break;
      default:
        // unsupported operator for partition pass-through
        return false;
    }
  }
  auto& table_scan = downCast<PhysicalTableScan>(child_ref.get());
  if (!table_scan.function.get_partition_info) {
    // this source does not expose partition information - skip
    return false;
  }
  // get the base columns by projecting over the projection_ids/column_ids
  std::vector<column_t> base_columns;
  if (!table_scan.function.projection_pushdown) {
    // Non-pushdown scans output every base column in order. Any projection
    // above the scan already maps references into that base-column space.
    base_columns = partition_columns;
  } else {
    if (!table_scan.projection_ids.empty()) {
      for (auto& partition_col : partition_columns) {
        if (partition_col >= table_scan.projection_ids.size()) {
          return false;
        }
        partition_col = table_scan.projection_ids[partition_col];
      }
    }
    for (const auto& partition_idx : partition_columns) {
      if (partition_idx >= table_scan.column_ids.size()) {
        return false;
      }
      base_columns.push_back(
        table_scan.column_ids[partition_idx].GetPrimaryIndex());
    }
  }
  // check if the source operator is partitioned by the grouping columns
  TableFunctionPartitionInput input(table_scan.bind_data.get(), base_columns);
  auto partition_info = table_scan.function.get_partition_info(context, input);
  if (partition_info != TablePartitionInfo::SINGLE_VALUE_PARTITIONS) {
    // we only support single-value partitions currently
    return false;
  }
  // we have single value partitions!
  return true;
}

static bool CanUsePerfectHashAggregate(ClientContext& context,
                                       LogicalAggregate& op,
                                       std::vector<idx_t>& bits_per_group) {
  if (op.grouping_sets.size() > 1 || !op.grouping_functions.empty()) {
    return false;
  }
  idx_t perfect_hash_bits = 0;
  const auto max_bits = PerfectHashBudget::MaxBits(context, op.expressions);
  for (idx_t group_idx = 0; group_idx < op.groups.size(); group_idx++) {
    auto& group = op.groups[group_idx];
    auto& stats = op.group_stats[group_idx];

    switch (group->GetReturnType().InternalType()) {
      case PhysicalType::INT8:
      case PhysicalType::INT16:
      case PhysicalType::INT32:
      case PhysicalType::INT64:
      case PhysicalType::UINT8:
      case PhysicalType::UINT16:
      case PhysicalType::UINT32:
      case PhysicalType::UINT64:
        break;
      default:
        // we only support simple integer types for perfect hashing
        return false;
    }
    // check if the group has stats available
    auto& group_type = group->GetReturnType();
    if (!stats) {
      // no stats, but we might still be able to use perfect hashing if the type
      // is small enough for small types we can just set the stats to [type_min,
      // type_max]
      switch (group_type.InternalType()) {
        case PhysicalType::INT8:
        case PhysicalType::INT16:
        case PhysicalType::UINT8:
        case PhysicalType::UINT16:
          break;
        default:
          // type is too large and there are no stats: skip perfect hashing
          return false;
      }
      // construct stats with the min and max value of the type
      stats = NumericStats::CreateUnknown(group_type).ToUnique();
      NumericStats::SetMin(*stats, Value::MinimumValue(group_type));
      NumericStats::SetMax(*stats, Value::MaximumValue(group_type));
    }
    auto& nstats = *stats;

    if (!NumericStats::HasMinMax(nstats)) {
      return false;
    }

    // we have a min and a max value for the stats: use that to figure out how
    // many bits we have we add two here, one for the NULL value, and one to
    // make the computation one-indexed (e.g. if min and max are the same, we
    // still need one entry in total)
    const auto range_h = [&]() -> hugeint_t {
      switch (group_type.InternalType()) {
        case PhysicalType::INT8:
          return GetRangeHugeint<int8_t>(nstats);
        case PhysicalType::INT16:
          return GetRangeHugeint<int16_t>(nstats);
        case PhysicalType::INT32:
          return GetRangeHugeint<int32_t>(nstats);
        case PhysicalType::INT64:
          return GetRangeHugeint<int64_t>(nstats);
        case PhysicalType::UINT8:
          return GetRangeHugeint<uint8_t>(nstats);
        case PhysicalType::UINT16:
          return GetRangeHugeint<uint16_t>(nstats);
        case PhysicalType::UINT32:
          return GetRangeHugeint<uint32_t>(nstats);
        case PhysicalType::UINT64:
          return GetRangeHugeint<uint64_t>(nstats);
        default:
          throw InternalException(
            "Unsupported type for perfect hash (should be caught before)");
      }
    }();

    uint64_t range;
    if (!Hugeint::TryCast(range_h, range)) {
      return false;
    }

    // bail out on any range bigger than 2^32
    if (range >= std::numeric_limits<int32_t>::max()) {
      return false;
    }

    range += 2;
    // figure out how many bits we need
    idx_t required_bits =
      PerfectHashBudget::RequiredBits(UnsafeNumericCast<uint32_t>(range));
    bits_per_group.push_back(required_bits);
    perfect_hash_bits += required_bits;
    // check if we have exceeded the bits for the hash
    if (perfect_hash_bits > max_bits) {
      // too many bits for perfect hash
      return false;
    }
  }
  for (auto& expression : op.expressions) {
    auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    const auto& function = aggregate.Function();
    if (aggregate.IsDistinct() || !function.HasStateCombineCallback()) {
      // distinct aggregates are not supported in perfect hash aggregates
      return false;
    }
    if (!function.HasGetStateTypeCallback() ||
        function.HasStateDestructorCallback()) {
      return false;
    }
    const auto layout = function.GetStateType(aggregate.BindInfo().get());
    const auto& name = function.GetName();
    if (function.GetArguments().size() == 1 &&
        layout.field.kind != AggregateFieldKind::LIST &&
        (name == "min" || name == "max" || name == "approx_count_distinct")) {
      continue;
    }
    if (function.HasExportAggregateStateCallback() ||
        function.HasImportAggregateStateCallback() ||
        !layout.field.IsFixedSize(layout.type)) {
      return false;
    }
  }
  return true;
}

static bool KeepsFirstColumns(const PhysicalProjection& projection,
                              const idx_t count) {
  idx_t column = 0;
  return absl::c_all_of(
    std::span(projection.select_list).first(count),
    [&](const std::unique_ptr<Expression>& expr) {
      return expr->GetExpressionType() == ExpressionType::BOUND_REF &&
             downCast<BoundReferenceExpression>(*expr).Index() == column++;
    });
}

static void ReuseHashes(PhysicalOperator& child,
                        PhysicalHashAggregate& group_by) {
  auto& to = group_by.grouped_aggregate_data;
  const auto count = to.GroupCount();
  std::vector<std::reference_wrapper<PhysicalProjection>> between;
  std::reference_wrapper<PhysicalOperator> source = child;
  while (source.get().type == PhysicalOperatorType::PROJECTION) {
    auto& projection = downCast<PhysicalProjection>(source.get());
    if (!KeepsFirstColumns(projection, count)) {
      return;
    }
    between.push_back(projection);
    source = projection.children[0];
  }
  if (source.get().type != PhysicalOperatorType::HASH_GROUP_BY) {
    return;
  }
  auto& below = downCast<PhysicalHashAggregate>(source.get());
  auto& from = below.grouped_aggregate_data;
  const auto has_one_set = [](const PhysicalHashAggregate& op) {
    return op.groupings.size() == 1 &&
           op.grouping_sets[0].size() == op.grouped_aggregate_data.GroupCount();
  };
  const auto is_constant_size = [](const LogicalType& type) {
    return TypeIsConstantSize(type.InternalType());
  };
  if (group_by.distinct_collection_info || !has_one_set(group_by) ||
      !has_one_set(below) || below.groupings[0].ReturnsTopGroups() ||
      from.GroupCount() < count || from.GroupCount() > 2 * count ||
      absl::c_all_of(to.group_types, is_constant_size) ||
      !absl::c_all_of(std::span(from.group_types).subspan(count),
                      is_constant_size)) {
    return;
  }
  from.hashed_groups = count;
  to.hash_column = below.types.size();
  below.types.push_back(LogicalType::HASH);
  for (; !between.empty(); between.pop_back()) {
    auto& projection = between.back().get();
    projection.select_list.push_back(std::make_unique<BoundReferenceExpression>(
      LogicalType::HASH, to.hash_column.GetIndex()));
    to.hash_column = projection.types.size();
    projection.types.push_back(LogicalType::HASH);
  }
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalAggregate& op) {
  D_ASSERT(op.children.size() == 1);

  std::reference_wrapper<PhysicalOperator> plan = CreatePlan(*op.children[0]);
  plan = ExtractAggregateExpressions(plan, op.expressions, op.groups,
                                     op.grouping_sets);
  SetGroupReads(plan, op);

  bool can_use_simple_aggregation = true;
  for (auto& expression : op.expressions) {
    auto& aggregate = downCast<BoundAggregateExpression>(*expression);
    if (!aggregate.Function().GetStateClusterUpdateCallback()) {
      // unsupported aggregate for simple aggregation: use hash aggregation
      can_use_simple_aggregation = false;
      break;
    }
  }

  // Check if all groups are valid
  if (op.group_stats.empty()) {
    op.group_stats.resize(op.groups.size());
  }
  auto group_validity = TupleDataValidityType::CANNOT_HAVE_NULL_VALUES;
  for (const auto& stats : op.group_stats) {
    if (stats && !stats->CanHaveNull()) {
      continue;
    }
    group_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES;
    break;
  }

  D_ASSERT(!op.groups.empty() || op.grouping_sets.size() <= 1);
  if (op.groups.empty()) {
    // no groups: use the dedicated ungrouped aggregate path
    auto& group_by = Make<PhysicalUngroupedAggregate>(
      op.types, std::move(op.expressions), op.estimated_cardinality,
      op.distinct_validity);
    group_by.children.push_back(plan);
    return group_by;
  }

  // groups! create a GROUP BY aggregator
  // use a partitioned or perfect hash aggregate if possible
  std::vector<column_t> partition_columns;
  std::vector<idx_t> required_bits;
  if (!op.removes_duplicates && can_use_simple_aggregation &&
      CanUsePartitionedAggregate(context, op, plan, partition_columns)) {
    auto& group_by = Make<PhysicalPartitionedAggregate>(
      context, op.types, std::move(op.expressions), std::move(op.groups),
      std::move(partition_columns), op.estimated_cardinality);
    group_by.children.push_back(plan);
    return group_by;
  }

  if (CanUsePerfectHashAggregate(context, op, required_bits)) {
    auto& group_by = Make<PhysicalPerfectHashAggregate>(
      context, op.types, std::move(op.expressions), std::move(op.groups),
      std::move(op.group_stats), std::move(required_bits),
      std::move(op.group_limit), op.estimated_cardinality);
    group_by.children.push_back(plan);
    return group_by;
  }

  auto& group_by = Make<PhysicalHashAggregate>(
    context, op.types, std::move(op.expressions), std::move(op.groups),
    std::move(op.grouping_sets), std::move(op.grouping_functions),
    op.estimated_cardinality, group_validity, op.distinct_validity);
  auto& data = downCast<PhysicalHashAggregate>(group_by).grouped_aggregate_data;
  data.group_limit = std::move(op.group_limit);
  data.group_stats = std::move(op.group_stats);
  ReuseHashes(plan, downCast<PhysicalHashAggregate>(group_by));
  group_by.children.push_back(plan);
  return group_by;
}

PhysicalOperator& PhysicalPlanGenerator::ExtractAggregateExpressions(
  PhysicalOperator& child, std::span<std::unique_ptr<Expression>> aggregates,
  std::span<std::unique_ptr<Expression>> groups,
  optional_ptr<std::vector<GroupingSet>> grouping_sets) {
  std::vector<std::unique_ptr<Expression>> expressions;
  std::vector<LogicalType> types;

  // bind sorted aggregates
  for (auto& aggr : aggregates) {
    auto& bound_aggr = downCast<BoundAggregateExpression>(*aggr);
    if (bound_aggr.GetOrderBys()) {
      // sorted aggregate!
      FunctionBinder::BindSortedAggregate(context, bound_aggr, groups,
                                          grouping_sets);
    }
  }
  expression_map_t<idx_t> dedupe_slots;
  auto add_slot = [&](std::unique_ptr<Expression>& expr) {
    const idx_t slot = expressions.size();
    types.push_back(expr->GetReturnType());
    if (!expr->IsVolatile()) {
      dedupe_slots.emplace(*expr, slot);
    }
    expressions.push_back(std::move(expr));
    return slot;
  };
  for (auto& group : groups) {
    const idx_t slot = add_slot(group);
    group = std::make_unique<BoundReferenceExpression>(types[slot], slot);
  }
  auto extract = [&](std::unique_ptr<Expression>& expr) {
    idx_t slot = expressions.size();
    if (!expr->IsVolatile()) {
      auto entry = dedupe_slots.find(*expr);
      if (entry != dedupe_slots.end()) {
        slot = entry->second;
      }
    }
    if (slot == expressions.size()) {
      slot = add_slot(expr);
    }
    expr = std::make_unique<BoundReferenceExpression>(types[slot], slot);
  };
  for (auto& aggr : aggregates) {
    auto& bound_aggr = downCast<BoundAggregateExpression>(*aggr);
    for (auto& child_expr : bound_aggr.GetChildrenMutable()) {
      extract(child_expr);
    }
    if (bound_aggr.GetFilter()) {
      extract(bound_aggr.GetFilterMutable());
    }
  }
  if (expressions.empty()) {
    return child;
  }
  // Skip the projection when it is an identity over the child's output: every
  // expression is a positional reference to its own column and all columns are
  // covered. The aggregate then reads the child directly instead of copying it
  // through a no-op projection (e.g. min(x) over a scan that already emits x).
  if (expressions.size() == child.types.size()) {
    idx_t pos = 0;
    const bool identity =
      absl::c_all_of(expressions, [&](const std::unique_ptr<Expression>& expr) {
        return expr->GetExpressionType() == ExpressionType::BOUND_REF &&
               downCast<BoundReferenceExpression>(*expr).Index() == pos++;
      });
    if (identity) {
      return child;
    }
  }
  auto& proj = Make<PhysicalProjection>(
    std::move(types), std::move(expressions), child.estimated_cardinality);
  proj.children.push_back(child);
  return proj;
}

}  // namespace duckdb
