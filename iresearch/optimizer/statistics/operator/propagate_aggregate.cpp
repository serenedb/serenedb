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

#include <absl/algorithm/container.h>

#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/common/enums/expression_type.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/core_functions/aggregate/distributive_functions.hpp"
#include "iresearch/function/partition_stats.hpp"
#include "iresearch/optimizer/column_binding_replacer.hpp"
#include "iresearch/optimizer/optimizer.hpp"
#include "iresearch/optimizer/statistics_propagator.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_expression_get.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/storage/storage_index.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

enum class SumOf : uint8_t {
  NOTHING,
  VALUES,
  BYTES,
  CHARACTERS,
};

struct AggregatedColumnInfo {
  idx_t aggr_idx;
  ColumnBinding binding;
  LogicalType input_type;
  LogicalType result_type;
  SumOf sum_of = SumOf::NOTHING;
};

struct ValueComparator {
  virtual ~ValueComparator() = default;
  virtual bool Compare(Value& lhs, Value& rhs) const = 0;
  virtual Value GetVal(const BaseStatistics& stats) const = 0;
};

template<typename StatsType>
struct MinValueComp : public ValueComparator {
  bool Compare(Value& lhs, Value& rhs) const override { return lhs < rhs; }
  Value GetVal(const BaseStatistics& stats) const override {
    return StatsType::Min(stats);
  }
};

template<typename StatsType>
struct MaxValueComp : public ValueComparator {
  bool Compare(Value& lhs, Value& rhs) const override { return lhs > rhs; }
  Value GetVal(const BaseStatistics& stats) const override {
    return StatsType::Max(stats);
  }
};

template<typename StatsType>
std::unique_ptr<ValueComparator> GetComparator(const Identifier& fun_name) {
  if (fun_name == "min") {
    return std::make_unique<MinValueComp<StatsType>>();
  }
  D_ASSERT(fun_name == "max");
  return std::make_unique<MaxValueComp<StatsType>>();
}

std::unique_ptr<ValueComparator> GetComparator(const Identifier& fun_name,
                                               const LogicalType& type) {
  if (type == LogicalType::VARCHAR) {
    return GetComparator<StringStats>(fun_name);
  } else if (type.IsNumeric() || type.IsTemporal()) {
    return GetComparator<NumericStats>(fun_name);
  }
  return nullptr;
}

bool IsSafeMinMaxCast(const LogicalType& source, const LogicalType& target) {
  if (source == target) {
    return true;
  }
  if (!source.IsIntegral() || !target.IsIntegral()) {
    return false;
  }
  LogicalType max_type;
  return LogicalType::DefaultTryGetMaxLogicalType(source, target, max_type) &&
         max_type == target;
}

bool TryGetColumnInfo(const Expression& expr, AggregatedColumnInfo& info) {
  if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
    const auto& col_ref = downCast<BoundColumnRefExpression>(expr);
    info.binding = col_ref.Binding();
    info.input_type = col_ref.GetReturnType().Base();
    info.result_type = info.input_type;
    return true;
  }
  if (!BoundCastExpression::IsCast(expr)) {
    return false;
  }
  const auto& cast = downCast<BoundFunctionExpression>(expr);
  const auto& cast_child = BoundCastExpression::Child(cast);
  if (cast_child.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
    return false;
  }
  const auto& col_ref = downCast<BoundColumnRefExpression>(cast_child);
  auto input_type = col_ref.GetReturnType().Base();
  if (!IsSafeMinMaxCast(input_type, BoundCastExpression::TargetType(cast))) {
    return false;
  }
  info.binding = col_ref.Binding();
  info.input_type = std::move(input_type);
  info.result_type = BoundCastExpression::TargetType(cast);
  return true;
}

bool TryGetLengthInfo(const Expression& expr, AggregatedColumnInfo& info) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  const auto& function = downCast<BoundFunctionExpression>(expr);
  const auto& name = function.Function().GetName();
  const bool in_bytes = name == "octet_length" || name == "strlen";
  const bool in_characters = name == "length" || name == "len" ||
                             name == "char_length" ||
                             name == "character_length";
  if (!in_bytes && !in_characters) {
    return false;
  }
  const auto& children = function.GetChildren();
  if (children.size() != 1 || children[0]->GetReturnType().IsNamed() ||
      !TryGetColumnInfo(*children[0], info)) {
    return false;
  }
  const bool is_text = info.input_type.id() == LogicalTypeId::VARCHAR;
  if (!is_text && info.input_type.id() != LogicalTypeId::BLOB) {
    return false;
  }
  info.result_type = function.GetReturnType();
  if (info.sum_of != SumOf::NOTHING) {
    info.sum_of = in_characters && is_text ? SumOf::CHARACTERS : SumOf::BYTES;
  }
  return true;
}

bool TryGetColumnOrLengthInfo(const Expression& expr,
                              AggregatedColumnInfo& info) {
  return TryGetColumnInfo(expr, info) || TryGetLengthInfo(expr, info);
}

bool TrySkipProjection(LogicalProjection& proj, AggregatedColumnInfo& info,
                       bool (*try_get_info)(const Expression&,
                                            AggregatedColumnInfo&)) {
  auto below = info;
  if (!try_get_info(proj.GetExpression(info.binding), below) ||
      !IsSafeMinMaxCast(below.result_type, info.input_type)) {
    return false;
  }
  below.result_type = std::move(info.result_type);
  info = std::move(below);
  return true;
}

enum class StatsValue : uint8_t {
  UNKNOWN,
  ALL_NULL,
  FOUND,
};

StatsValue TryGetValueFromStats(const PartitionStatistics& stats,
                                const StorageIndex& storage_index,
                                const ValueComparator& comparator,
                                const LogicalType& result_type, Value& result) {
  if (!stats.partition_row_group) {
    return StatsValue::UNKNOWN;
  }
  auto column_stats =
    stats.partition_row_group->GetColumnStatistics(storage_index);
  if (!column_stats) {
    return StatsValue::UNKNOWN;
  }
  if (!stats.partition_row_group->MinMaxIsExact(storage_index)) {
    return StatsValue::UNKNOWN;
  }
  if (!column_stats->CanHaveNoNull()) {
    return StatsValue::ALL_NULL;
  }
  if (column_stats->GetStatsType() == StatisticsType::NUMERIC_STATS) {
    if (!NumericStats::HasMinMax(*column_stats)) {
      return StatsValue::UNKNOWN;
    }
  } else {
    D_ASSERT(column_stats->GetStatsType() == StatisticsType::STRING_STATS);
    if (!StringStats::HasMinMax(*column_stats)) {
      return StatsValue::UNKNOWN;
    }
    if (StringStats::GetMinType(*column_stats) !=
          StringStatsType::EXACT_STATS ||
        StringStats::GetMaxType(*column_stats) !=
          StringStatsType::EXACT_STATS) {
      // string stats are not exact - we cannot use the value from the stats
      return StatsValue::UNKNOWN;
    }
  }
  result = comparator.GetVal(*column_stats);
  if (result.type().HasBase()) {
    result = result.WithType(result.type().Base());
  }
  if (result.type() == result_type) {
    return StatsValue::FOUND;
  }
  auto cast = result.DefaultTryCastAs(result_type);
  if (!cast) {
    return StatsValue::UNKNOWN;
  }
  result = std::move(*cast);
  return StatsValue::FOUND;
}

bool HasAnswer(const BaseStatistics& stats, const AggregatedColumnInfo& info) {
  if (!stats.ValueCount().IsValid()) {
    return false;
  }
  if (info.sum_of == SumOf::NOTHING) {
    return true;
  }
  const bool sums_lengths =
    stats.GetStatsType() == StatisticsType::STRING_STATS;
  return stats.Sum() && sums_lengths == (info.sum_of != SumOf::VALUES) &&
         (info.sum_of != SumOf::CHARACTERS ||
          !StringStats::CanContainUnicode(stats));
}

std::optional<Value> TryGetCountOrSum(
  std::span<const PartitionStatistics> partitions,
  const StorageIndex& storage_index, const AggregatedColumnInfo& info,
  const LogicalType& result_type) {
  idx_t count = 0;
  hugeint_t sum = 0;
  for (const auto& partition : partitions) {
    if (partition.count_type == CountType::COUNT_APPROXIMATE ||
        !partition.partition_row_group) {
      return std::nullopt;
    }
    const auto stats =
      partition.partition_row_group->GetColumnStatistics(storage_index);
    if (!stats || !HasAnswer(*stats, info)) {
      return std::nullopt;
    }
    count += stats->ValueCount().GetIndex();
    if (info.sum_of != SumOf::NOTHING &&
        !Hugeint::TryAddInPlace(sum, *stats->Sum())) {
      return std::nullopt;
    }
  }
  if (info.sum_of == SumOf::NOTHING) {
    return Value::BIGINT(NumericCast<int64_t>(count));
  }
  return count == 0 ? Value(result_type)
                    : Value::HUGEINT(sum).WithType(result_type);
}

bool GroupingSetCanIntroduceNull(const LogicalAggregate& aggr,
                                 idx_t group_idx) {
  if (aggr.grouping_sets.empty()) {
    return false;
  }
  const auto projection_idx = ProjectionIndex(group_idx);
  for (const auto& grouping_set : aggr.grouping_sets) {
    if (grouping_set.find(projection_idx) == grouping_set.end()) {
      return true;
    }
  }
  return false;
}

bool ReturnsInputValue(const BoundAggregateExpression& aggregate) {
  return aggregate.Function().GetStatisticsCallback() ==
           AggregateFunction::PropagateInputValueStats &&
         !aggregate.GetFilter();
}

}  // namespace

void StatisticsPropagator::TryExecuteAggregates(
  LogicalAggregate& aggr, std::unique_ptr<LogicalOperator>& node_ptr) {
  if (!aggr.groups.empty()) {
    // not possible with groups
    return;
  }
  if (aggr.expressions.empty()) {
    return;
  }
  // check if all aggregates are COUNT, SUM, MIN or MAX
  std::vector<idx_t> count_star_idxs;
  std::vector<AggregatedColumnInfo> min_max_columns;
  std::vector<std::unique_ptr<ValueComparator>> comparators;
  std::vector<AggregatedColumnInfo> count_sum_columns;

  for (idx_t i = 0; i < aggr.expressions.size(); i++) {
    auto& aggr_ref = aggr.expressions[i];
    if (aggr_ref->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
      // not an aggregate
      return;
    }
    auto& aggr_expr = downCast<BoundAggregateExpression>(*aggr_ref);
    if (aggr_expr.GetFilter()) {
      // aggregate has a filter - bail
      return;
    }
    if (aggr_expr.StateExportMode() == AggregateStateExportMode::STATE_EXPORT) {
      // aggregate is in state export mode - cannot replace with a constant
      return;
    }
    auto& fun_name = aggr_expr.Function().GetName();
    if (fun_name == "min" || fun_name == "max") {
      if (aggr_expr.GetChildren().size() != 1) {
        return;
      }
      AggregatedColumnInfo column_info{.aggr_idx = i};
      if (!TryGetColumnInfo(*aggr_expr.GetChildren()[0], column_info)) {
        return;
      }
      min_max_columns.push_back(column_info);
      auto comparator = GetComparator(fun_name, column_info.input_type);
      if (!comparator) {
        // Type has no min max statistics
        return;
      }
      comparators.push_back(std::move(comparator));
    } else if (fun_name == "count_star") {
      count_star_idxs.push_back(i);
    } else if (fun_name == "count" || fun_name == "sum" ||
               fun_name == "sum_no_overflow") {
      if (aggr_expr.IsDistinct() || aggr_expr.GetChildren().size() != 1) {
        return;
      }
      const auto& child = *aggr_expr.GetChildren()[0];
      AggregatedColumnInfo column_info{
        .aggr_idx = i,
        .sum_of = fun_name == "count" ? SumOf::NOTHING : SumOf::VALUES};
      if ((column_info.sum_of == SumOf::VALUES &&
           child.GetReturnType().IsNamed()) ||
          !TryGetColumnOrLengthInfo(child, column_info)) {
        return;
      }
      count_sum_columns.push_back(std::move(column_info));
    } else {
      // aggregate is not count, sum, min or max - bail
      return;
    }
  }

  // skip any projections
  std::reference_wrapper<LogicalOperator> child_ref = *aggr.children[0];
  while (child_ref.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& proj = downCast<LogicalProjection>(child_ref.get());
    for (auto& column_info : min_max_columns) {
      if (!TrySkipProjection(proj, column_info, TryGetColumnInfo)) {
        return;
      }
    }
    for (auto& column_info : count_sum_columns) {
      if (!TrySkipProjection(proj, column_info, TryGetColumnOrLengthInfo)) {
        return;
      }
    }
    child_ref = *child_ref.get().children[0];
  }

  if (child_ref.get().type != LogicalOperatorType::LOGICAL_GET) {
    // child must be a LOGICAL_GET
    return;
  }
  if (aggr.children[0]->HasVolatileExpressions()) {
    return;
  }
  auto& get = downCast<LogicalGet>(child_ref.get());
  if (!get.function.get_partition_stats) {
    // GET does not support getting the partition stats
    return;
  }
  if (get.extra_info.sample_options) {
    // only use row group statistics if we query the whole table
    return;
  }
  if (!count_sum_columns.empty() && get.table_filters.HasFilters()) {
    return;
  }
  for (const auto& column_info : count_sum_columns) {
    const auto entry = statistics_map.find(column_info.binding);
    if (entry == statistics_map.end()) {
      if (column_info.sum_of != SumOf::NOTHING) {
        return;
      }
    } else if (!HasAnswer(*entry->second, column_info)) {
      return;
    }
  }

  // we can do the rewrite! get the stats - with filters, per row group, which a
  // partial precomputation scans or skips; without, whatever partitions the
  // scan answers fastest with
  GetPartitionStatsInput input(get.function, get.bind_data.get());
  input.row_groups =
    get.table_filters.HasFilters() && get.function.set_partitions_to_scan;
  D_ASSERT(count_sum_columns.empty() || !input.row_groups);
  auto partition_stats = get.function.get_partition_stats(context, input);
  if (partition_stats.empty()) {
    // no partition stats found
    return;
  }

  std::vector<StorageIndex> min_max_storage_indexes(min_max_columns.size());
  for (idx_t i = 0; i < min_max_columns.size(); i++) {
    auto& binding = min_max_columns[i].binding;
    auto& column_index = get.GetColumnIndex(binding);
    if (!get.TryGetStorageIndex(column_index, min_max_storage_indexes[i])) {
      //! Can't get a storage index for this column, so it doesn't have stats we
      //! can use This happens when we're dealing with a generated column for
      //! example
      return;
    }
  }

  std::vector<std::unique_ptr<Expression>> agg_results(aggr.expressions.size());
  bool need_to_scan = false;
  std::vector<idx_t> scan_partition_indices;
  // we can keep execute eager aggregate if all partitions could be either
  // filtered entirely or remained entirely
  if (get.table_filters.HasFilters()) {
    struct ColumnFilter {
      StorageIndex column;
      const ExpressionFilter& filter;
    };
    std::vector<ColumnFilter> filters;
    filters.reserve(get.table_filters.FilterCount());
    for (const auto& entry : get.table_filters) {
      StorageIndex column;
      if (!get.TryGetStorageIndex(get.GetColumnIndex(entry.GetIndex()),
                                  column)) {
        return;
      }
      filters.emplace_back(
        std::move(column),
        ExpressionFilter::GetExpressionFilter(
          entry.Filter(), "AggregateStats::CheckPartitionFilters"));
    }
    std::vector<PartitionStatistics> precomputed_partition_stats;
    for (idx_t partition_idx = 0; partition_idx < partition_stats.size();
         partition_idx++) {
      auto& stats = partition_stats[partition_idx];
      if (!stats.partition_row_group) {
        return;
      }
      auto filter_result = FilterPropagateResult::FILTER_ALWAYS_TRUE;
      for (const auto& [column, filter] : filters) {
        auto& row_group = *stats.partition_row_group;
        const auto column_stats =
          row_group.MinMaxIsExact(column)
            ? row_group.GetColumnStatistics(column)
            : optionally_owned_ptr<const BaseStatistics>();
        if (!column_stats) {
          // a partition the statistics cannot settle is scanned, unless another
          // filter rules it out
          filter_result = FilterPropagateResult::NO_PRUNING_POSSIBLE;
          continue;
        }
        auto col_filter_result = filter.CheckStatistics(context, *column_stats);
        if (col_filter_result == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
          // all data in this partition is filtered out, remove this partition
          // entirely
          filter_result = FilterPropagateResult::FILTER_ALWAYS_FALSE;
          break;
        }
        if (col_filter_result != FilterPropagateResult::FILTER_ALWAYS_TRUE) {
          filter_result = col_filter_result;
        }
      }
      switch (filter_result) {
        case FilterPropagateResult::FILTER_ALWAYS_TRUE:
          precomputed_partition_stats.push_back(std::move(stats));
          break;
        case FilterPropagateResult::FILTER_ALWAYS_FALSE:
          break;
        default:
          need_to_scan = true;
          scan_partition_indices.push_back(partition_idx);
          break;
      }
    }
    if (precomputed_partition_stats.empty()) {
      // no partitions can be pre-computed
      return;
    }
    partition_stats = std::move(precomputed_partition_stats);
  }

  if (partition_stats.empty()) {
    // no partitions can be pre-computed
    return;
  }

  if (!min_max_columns.empty()) {
    // Execute min/max aggregates on partition statistics
    for (idx_t agg_idx = 0; agg_idx < min_max_storage_indexes.size();
         agg_idx++) {
      const auto& storage_index = min_max_storage_indexes[agg_idx];
      const auto& result_type = min_max_columns[agg_idx].result_type;
      auto& comparator = comparators[agg_idx];

      Value agg_result(result_type);
      for (auto& partition : partition_stats) {
        Value rhs;
        switch (TryGetValueFromStats(partition, storage_index, *comparator,
                                     result_type, rhs)) {
          case StatsValue::UNKNOWN:
            return;
          case StatsValue::ALL_NULL:
            break;
          case StatsValue::FOUND:
            if (agg_result.IsNull() || !comparator->Compare(agg_result, rhs)) {
              agg_result = std::move(rhs);
            }
            break;
        }
      }
      agg_results[min_max_columns[agg_idx].aggr_idx] =
        std::make_unique<BoundConstantExpression>(agg_result);
    }
  }
  if (!count_star_idxs.empty()) {
    // Execute count_star aggregates on partition statistics
    idx_t count = 0;
    for (const auto& stats : partition_stats) {
      if (stats.count_type == CountType::COUNT_APPROXIMATE) {
        // we cannot get an exact count
        return;
      }
      count += stats.count;
    }
    for (const auto count_star_idx : count_star_idxs) {
      agg_results[count_star_idx] = std::make_unique<BoundConstantExpression>(
        Value::BIGINT(NumericCast<int64_t>(count)));
    }
  }
  for (const auto& column_info : count_sum_columns) {
    StorageIndex storage_index;
    if (!get.TryGetStorageIndex(get.GetColumnIndex(column_info.binding),
                                storage_index)) {
      return;
    }
    auto result =
      TryGetCountOrSum(partition_stats, storage_index, column_info,
                       aggr.expressions[column_info.aggr_idx]->GetReturnType());
    if (!result) {
      return;
    }
    agg_results[column_info.aggr_idx] =
      std::make_unique<BoundConstantExpression>(std::move(*result));
  }

  if (need_to_scan) {
    // Partial precomputation: some partitions need scanning
    // Insert a LogicalProjection above the aggregate that combines pre-computed
    // constants with scan results
    if (!get.function.set_partitions_to_scan) {
      // scan does not support partition filtering - or cannot promise that the
      // partitions it scans at execution are those it listed here, so that a
      // skipped partition would be scanned (and counted) again
      return;
    }

    // Build projection expressions that merge pre-computed values with
    // aggregate results
    auto proj_index = optimizer.binder.GenerateTableIndex();
    std::vector<std::unique_ptr<Expression>> proj_expressions;
    for (idx_t i = 0; i < aggr.expressions.size(); i++) {
      auto& aggr_expr =
        downCast<BoundAggregateExpression>(*aggr.expressions[i]);
      auto& fun_name = aggr_expr.Function().GetName();

      // Reference to the aggregate output column
      auto agg_col_ref = std::make_unique<BoundColumnRefExpression>(
        aggr_expr.GetReturnType(),
        ColumnBinding(aggr.aggregate_index, ProjectionIndex(i)));

      if (fun_name == "count_star") {
        // pre_count + count_star_from_scan
        auto& pre_count_expr = agg_results[i];
        auto add_expr = optimizer.BindScalarFunction(
          "+", pre_count_expr->Copy(), std::move(agg_col_ref));
        add_expr->SetAlias(aggr.expressions[i]->GetAlias());
        proj_expressions.push_back(std::move(add_expr));
      } else if (fun_name == "min" || fun_name == "max") {
        // For min: COALESCE(least(pre_min, agg_min), pre_min)
        // For max: COALESCE(greatest(pre_max, agg_max), pre_max)
        auto& pre_val_expr = agg_results[i];
        auto merged = optimizer.BindScalarFunction(
          fun_name == "min" ? "least" : "greatest", pre_val_expr->Copy(),
          std::move(agg_col_ref));
        auto coalesce = std::make_unique<BoundOperatorExpression>(
          ExpressionType::OPERATOR_COALESCE, aggr_expr.GetReturnType());
        coalesce->GetChildrenMutable().push_back(std::move(merged));
        coalesce->GetChildrenMutable().push_back(pre_val_expr->Copy());
        coalesce->SetAlias(aggr.expressions[i]->GetAlias());
        proj_expressions.push_back(std::move(coalesce));
      }
    }

    // Tell the scan to only scan partitions whose aggregates were NOT
    // pre-computed
    get.SetPartitionsToScan(std::move(scan_partition_indices));

    // Create LogicalProjection above the aggregate
    auto projection = std::make_unique<LogicalProjection>(
      proj_index, std::move(proj_expressions));
    projection->children.push_back(std::move(node_ptr));

    ColumnBindingReplacer replacer;
    for (idx_t i = 0; i < aggr.expressions.size(); i++) {
      auto old_binding =
        ColumnBinding(aggr.aggregate_index, ProjectionIndex(i));
      auto new_binding = ColumnBinding(proj_index, ProjectionIndex(i));
      replacer.replacement_bindings.emplace_back(old_binding, new_binding);
    }

    replacer.stop_operator = projection.get();
    node_ptr = std::move(projection);
    types_resolved = false;
    replacer.VisitOperator(*root);
    return;
  }

  // Set column names
  std::vector<LogicalType> types;
  for (idx_t expr_idx = 0; expr_idx < agg_results.size(); expr_idx++) {
    types.push_back(agg_results[expr_idx]->GetReturnType());
    agg_results[expr_idx]->SetAlias(aggr.expressions[expr_idx]->GetAlias());
  }

  std::vector<std::vector<std::unique_ptr<Expression>>> expressions;
  expressions.push_back(std::move(agg_results));
  auto expression_get = std::make_unique<LogicalExpressionGet>(
    aggr.aggregate_index, std::move(types), std::move(expressions));
  expression_get->children.push_back(
    std::make_unique<LogicalDummyScan>(aggr.group_index));
  node_ptr = std::move(expression_get);
  types_resolved = false;
}

std::unique_ptr<NodeStatistics> StatisticsPropagator::PropagateStatistics(
  LogicalAggregate& aggr, std::unique_ptr<LogicalOperator>& node_ptr) {
  // first propagate statistics in the child node
  node_stats = PropagateStatistics(aggr.children[0]);

  // handle the groups: simply propagate statistics and assign the stats to the
  // group binding
  const bool annotate = mode == StatisticsPropagationMode::FULL;
  if (annotate) {
    aggr.group_stats.resize(aggr.groups.size());
  }
  for (idx_t group_idx = 0; group_idx < aggr.groups.size(); group_idx++) {
    auto stats = PropagateExpression(aggr.groups[group_idx]);
    if (stats && GroupingSetCanIntroduceNull(aggr, group_idx)) {
      stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
    }
    if (annotate) {
      aggr.group_stats[group_idx] = stats ? stats->ToUnique() : nullptr;
    }
    if (!stats) {
      continue;
    }
    ColumnBinding group_binding(aggr.group_index, ProjectionIndex(group_idx));
    statistics_map[group_binding] = std::move(stats);
  }

  // propagate statistics in the aggregates
  const bool groups_have_rows =
    !aggr.groups.empty() &&
    absl::c_none_of(aggr.grouping_sets,
                    [](const GroupingSet& set) { return set.empty(); });
  for (idx_t aggregate_idx = 0; aggregate_idx < aggr.expressions.size();
       aggregate_idx++) {
    auto& expr = aggr.expressions[aggregate_idx];

    auto stats = PropagateExpression(expr);
    if (!stats) {
      continue;
    }
    if (groups_have_rows &&
        expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
      auto& aggregate = downCast<BoundAggregateExpression>(*expr);
      bool is_never_null = ReturnsInputValue(aggregate);
      auto& children = aggregate.GetChildrenMutable();
      const auto& name = aggregate.Function().GetName();
      const auto value_count =
        name == ArgMinNullsLastFun::Name || name == ArgMaxNullsLastFun::Name
          ? 1
          : children.size();
      for (idx_t child_idx = 0; is_never_null && child_idx < value_count;
           child_idx++) {
        const auto child_stats = PropagateExpression(children[child_idx]);
        is_never_null = child_stats && !child_stats->CanHaveNull();
      }
      if (is_never_null) {
        stats->Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);
      }
    }
    ColumnBinding aggregate_binding(aggr.aggregate_index,
                                    ProjectionIndex(aggregate_idx));
    statistics_map[aggregate_binding] = std::move(stats);
  }

  // check whether all inputs to the aggregate functions are valid
  TupleDataValidityType distinct_validity =
    TupleDataValidityType::CANNOT_HAVE_NULL_VALUES;
  for (const auto& aggr_ref : aggr.expressions) {
    if (distinct_validity == TupleDataValidityType::CAN_HAVE_NULL_VALUES) {
      break;
    }
    if (aggr_ref->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
      // Bail if it's not a bound aggregate
      distinct_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES;
      break;
    }
    auto& aggr_expr = downCast<BoundAggregateExpression>(*aggr_ref);
    for (const auto& child : aggr_expr.GetChildren()) {
      if (child->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
        // Bail if bound aggregate child is not a colref
        distinct_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES;
        break;
      }
      const auto& col_ref = downCast<BoundColumnRefExpression>(*child);
      auto it = statistics_map.find(col_ref.Binding());
      if (it == statistics_map.end() || !it->second ||
          it->second->CanHaveNull()) {
        // Bail if no stats or if there can be a NULL
        distinct_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES;
        break;
      }
    }
  }
  if (annotate) {
    aggr.distinct_validity = distinct_validity;
  }

  const auto is_ungrouped = aggr.groups.empty();
  const auto grouping_set_count = std::max<idx_t>(aggr.grouping_sets.size(), 1);
  const auto empty_set_count = NumericCast<idx_t>(absl::c_count_if(
    aggr.grouping_sets,
    [](const GroupingSet& grouping_set) { return grouping_set.empty(); }));
  // after we propagate statistics - try to directly execute aggregates using
  // statistics
  TryExecuteAggregates(aggr, node_ptr);

  if (is_ungrouped) {
    // Each empty grouping set returns exactly one row, even over empty input
    return std::make_unique<NodeStatistics>(grouping_set_count,
                                            grouping_set_count);
  }
  // the max cardinality of an aggregate is the max cardinality of the input
  // (i.e. when every row is a unique group), once for every grouping set with
  // keys
  if (grouping_set_count > 1 && node_stats) {
    const auto keyed_set_count = grouping_set_count - empty_set_count;
    NodeStatistics keyed_sets(keyed_set_count, keyed_set_count);
    NodeStatistics empty_sets(empty_set_count, empty_set_count);
    MultiplyCardinalities(node_stats, keyed_sets);
    AddCardinalities(node_stats, empty_sets);
  }
  return std::move(node_stats);
}

}  // namespace duckdb
