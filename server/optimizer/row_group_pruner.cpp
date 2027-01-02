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

#include "server/optimizer/row_group_pruner.hpp"

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>

#include <algorithm>
#include <cmath>
#include <numeric>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/join/filter_pushdown.hpp"
#include "server/execution/scan/row_group_reorderer.hpp"
#include "server/function/partition_stats.hpp"
#include "server/optimizer/expression_heuristics.hpp"
#include "server/optimizer/join_filter_pushdown.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/limit.hpp"
#include "server/planner/operator/order.hpp"

namespace duckdb {

static std::shared_ptr<const Expression> LimitNodeExpression(
  const BoundLimitNode& node) {
  if (node.Type() == LimitNodeType::EXPRESSION_VALUE) {
    return std::shared_ptr<const Expression>(node.GetValueExpression().Copy());
  }
  return std::shared_ptr<const Expression>(
    std::make_unique<BoundConstantExpression>(
      Value::BIGINT(NumericCast<int64_t>(node.GetConstantValue()))));
}

std::unique_ptr<LogicalOperator> RowGroupPruner::Optimize(
  std::unique_ptr<LogicalOperator> op) {
  OrderFewGroups(*op);
  if (!TryOptimize(*op)) {
    for (auto& child : op->children) {
      child = Optimize(std::move(child));
    }
  }

  return op;
}

static bool ReturnsEveryGroup(const LogicalOperator& op) {
  if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return false;
  }
  const auto& aggregate = downCast<LogicalAggregate>(op);
  return aggregate.GroupsOnce() && GroupedAggregateData::CanLimitGroups(
                                     aggregate.groups, aggregate.expressions);
}

void RowGroupPruner::OrderFewGroups(LogicalOperator& op) const {
  if (op.type != LogicalOperatorType::LOGICAL_LIMIT ||
      !ReturnsEveryGroup(*op.children[0])) {
    return;
  }
  auto& aggregate = downCast<LogicalAggregate>(*op.children[0]);
  const auto limit = downCast<LogicalLimit>(op).TotalRows();
  if (!limit.IsValid() || limit.GetIndex() == 0 ||
      limit.GetIndex() > STANDARD_VECTOR_SIZE ||
      aggregate.expressions.empty() || aggregate.removes_duplicates) {
    return;
  }
  const auto groups = aggregate.EstimateCardinality(context);
  const auto first =
    FindGroupLimitOrder(context, aggregate,
                        static_cast<double>(limit.GetIndex()) /
                          static_cast<double>(std::max<idx_t>(groups, 1)));
  if (first.row_groups == 0) {
    return;
  }
  std::vector<BoundOrderByNode> orders;
  orders.reserve(aggregate.groups.size());
  const auto add = [&](const idx_t group, const OrderModifiers modifiers) {
    orders.emplace_back(
      modifiers.order_type, modifiers.null_type,
      std::make_unique<BoundColumnRefExpression>(
        aggregate.groups[group]->GetReturnType(),
        ColumnBinding(aggregate.group_index, ProjectionIndex(group))));
  };
  add(first.group, first.modifiers);
  for (idx_t group = 0; group < aggregate.groups.size(); group++) {
    if (group != first.group) {
      add(group,
          OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
    }
  }
  auto order = std::make_unique<LogicalOrder>(std::move(orders));
  order->SetEstimatedCardinality(groups);
  order->children.push_back(std::move(op.children[0]));
  op.children[0] = std::move(order);
}

static optional_idx GroupsOfRows(const LogicalOperator& op,
                                 const optional_idx limit,
                                 const optional_idx offset) {
  idx_t groups;
  if (!limit.IsValid() || !offset.IsValid() ||
      !TryAddOperator::Operation(limit.GetIndex(), offset.GetIndex(), groups) ||
      !ReturnsEveryGroup(op)) {
    return optional_idx();
  }
  return groups;
}

static bool ReadsRowsOf(const LogicalOperator& op, const LogicalGet& scan) {
  auto child = op.children[0].get();
  while (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
    child = child->children[0].get();
  }
  return child == &scan;
}

static idx_t CostOf(
  const std::vector<std::unique_ptr<Expression>>& expressions) {
  return absl::c_accumulate(
    expressions, idx_t(0),
    [](const idx_t cost, const std::unique_ptr<Expression>& expression) {
      return std::saturating_add(cost, ExpressionHeuristics::Cost(*expression));
    });
}

static optional_idx CostDownTo(const LogicalOperator& op,
                               const LogicalGet& scan) {
  static constexpr idx_t COST_OF_OPERATOR = 200;
  if (&op == &scan) {
    return 0;
  }
  for (const auto& child : op.children) {
    const auto below = CostDownTo(*child, scan);
    if (!below.IsValid()) {
      continue;
    }
    const auto computes_only =
      op.type == LogicalOperatorType::LOGICAL_PROJECTION ||
      op.type == LogicalOperatorType::LOGICAL_FILTER ||
      op.type == LogicalOperatorType::LOGICAL_UNION;
    return std::saturating_add(
      below.GetIndex(),
      std::saturating_add(CostOf(op.expressions),
                          computes_only ? 0 : COST_OF_OPERATOR));
  }
  return optional_idx();
}

idx_t RowGroupPruner::CostAboveScan(const LogicalAggregate& aggregate,
                                    const LogicalGet& scan) {
  const auto cost = CostDownTo(*aggregate.children[0], scan);
  return absl::c_accumulate(
    aggregate.expressions, cost.IsValid() ? cost.GetIndex() : 0,
    [](const idx_t sum, const std::unique_ptr<Expression>& expression) {
      return std::saturating_add(
        sum,
        CostOf(downCast<BoundAggregateExpression>(*expression).GetChildren()));
    });
}

static idx_t CostOfKeptRows(ClientContext& context, LogicalOperator& groups,
                            const LogicalGet& scan, const idx_t limit) {
  static constexpr idx_t COST_OF_UPDATE = 5;
  static constexpr idx_t COST_OF_OWN_MEMORY = 50;
  if (groups.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
    return 0;
  }
  auto& aggregate = downCast<LogicalAggregate>(groups);
  auto cost = RowGroupPruner::CostAboveScan(aggregate, scan);
  for (const auto& expression : aggregate.expressions) {
    const auto& function =
      downCast<BoundAggregateExpression>(*expression).Function();
    cost = std::saturating_add(cost, function.HasStateDestructorCallback()
                                       ? COST_OF_OWN_MEMORY
                                       : COST_OF_UPDATE);
  }
  const auto kept_part =
    std::min(1., static_cast<double>(limit) /
                   static_cast<double>(std::max<idx_t>(
                     aggregate.EstimateCardinality(context), 1)));
  return LossyNumericCast<idx_t>(static_cast<double>(cost) * kept_part);
}

static bool TellGroupsApart(const JoinFilterPushdownColumn& column,
                            const LogicalType& type) {
  const auto is_the_column =
    !column.input_expression ||
    column.input_expression->GetExpressionClass() == ExpressionClass::BOUND_REF;
  return is_the_column && (type == LogicalType::VARCHAR ||
                           RowGroupOrderKeys::HoldValuesOf(type));
}

static bool ReturnsEveryRowItReads(LogicalGet& scan) {
  return !scan.extra_info.sample_options &&
         (!scan.table_filters.HasFilters() ||
          (scan.function.supports_pushdown_filter &&
           scan.FiltersBeforeLimit()));
}

bool RowGroupPruner::TryOptimize(LogicalOperator& op) const {
  optional_idx row_limit;
  optional_idx row_offset;
  bool push_limit = true;

  if (op.type != LogicalOperatorType::LOGICAL_LIMIT) {
    return false;
  }

  auto& logical_limit = downCast<LogicalLimit>(op);
  GetLimitAndOffset(logical_limit, row_limit, row_offset);
  auto logical_order = FindLogicalOrder(logical_limit);
  if (!logical_order) {
    return false;
  }

  // Only reorder row groups if there are no additional limit operators since
  // they could modify the order
  optional_idx group_limit;
  optional_ptr<LogicalOperator> groups;
  idx_t kept_groups = 0;
  std::reference_wrapper<LogicalOperator> current_op = *logical_order;
  while (!current_op.get().children.empty()) {
    if (current_op.get().children.size() > 1) {
      return false;
    }

    const auto op_type = current_op.get().type;
    if (op_type == LogicalOperatorType::LOGICAL_LIMIT) {
      return false;
    }
    if (op_type == LogicalOperatorType::LOGICAL_FILTER ||
        op_type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
        op_type == LogicalOperatorType::LOGICAL_WINDOW ||
        op_type == LogicalOperatorType::LOGICAL_UNNEST ||
        op_type == LogicalOperatorType::LOGICAL_SAMPLE) {
      group_limit = GroupsOfRows(current_op, row_limit, row_offset);
      if (group_limit.IsValid()) {
        groups = current_op.get();
        kept_groups = group_limit.GetIndex();
      }
      row_limit.SetInvalid();
      row_offset.SetInvalid();
      push_limit = false;
    }
    current_op = *current_op.get().children[0];
  }

  ColumnIndex column_index;
  const auto& order_key =
    downCast<BoundColumnRefExpression>(*logical_order->orders[0].expression);
  const auto scans = JoinFilterPushdownOptimizer::GetPushdownFilterTargets(
    *logical_order->children[0], order_key.Binding(), true);
  auto logical_get = FindOrderedScan(scans, column_index);
  if (!logical_get) {
    return false;
  }
  if (!TellGroupsApart(scans[0].columns[0], order_key.GetReturnType())) {
    group_limit.SetInvalid();
  }
  StorageIndex storage_index;
  if (!logical_get->TryGetStorageIndex(column_index, storage_index)) {
    return false;
  }

  if (!ReturnsEveryRowItReads(*logical_get)) {
    group_limit.SetInvalid();
    row_limit.SetInvalid();
    row_offset.SetInvalid();
    push_limit = false;
  }

  // We can use the RowGroupReorderer!
  const auto single_order_key = logical_order->orders.size() == 1;
  const auto& primary_order = logical_order->orders[0];
  auto options = CreateRowGroupReordererOptions(
    row_limit, row_offset, group_limit, primary_order, *logical_get,
    storage_index, logical_limit, single_order_key, push_limit);
  if (!options) {
    return false;
  }
  options->cost_above =
    groups ? CostOfKeptRows(context, *groups, *logical_get, kept_groups) : 0;
  logical_get->SetScanOrder(context, std::move(options));

  return true;
}

void RowGroupPruner::GetLimitAndOffset(const LogicalLimit& logical_limit,
                                       optional_idx& row_limit,
                                       optional_idx& row_offset) const {
  // UNSET = no LIMIT = unbounded; leave row_limit invalid.
  if (logical_limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    row_limit = logical_limit.limit_val.GetConstantValue();
  }

  if (logical_limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
    row_offset = logical_limit.offset_val.GetConstantValue();
  } else if (logical_limit.offset_val.Type() == LimitNodeType::UNSET) {
    row_offset = 0;
  }
}

optional_ptr<LogicalOrder> RowGroupPruner::FindLogicalOrder(
  const LogicalLimit& logical_limit) const {
  std::reference_wrapper<LogicalOperator> current_op =
    *logical_limit.children[0];
  while (current_op.get().type == LogicalOperatorType::LOGICAL_PROJECTION) {
    current_op = *current_op.get().children[0];
  }

  if (current_op.get().type != LogicalOperatorType::LOGICAL_ORDER_BY) {
    return nullptr;
  }

  auto& logical_order = downCast<LogicalOrder>(current_op.get());
  auto order_column_type = logical_order.orders[0].expression->GetReturnType();
  if (!order_column_type.IsNumeric() && !order_column_type.IsTemporal() &&
      order_column_type != LogicalType::VARCHAR) {
    return nullptr;
  }

  if (logical_order.orders[0].expression->GetExpressionType() !=
      ExpressionType::BOUND_COLUMN_REF) {
    return nullptr;
  }

  return logical_order;
}

optional_ptr<LogicalGet> RowGroupPruner::FindOrderedScan(
  const std::vector<PushdownFilterTarget>& scans, ColumnIndex& column_index) {
  if (scans.size() != 1) {
    return nullptr;
  }

  auto& pushed_column = scans[0].columns[0];
  if (!RuntimeFilterCastUtil::PreservesStorageOrdering(pushed_column)) {
    // Field extractions and casts that can fail cannot use the raw column's
    // ordering statistics.
    return nullptr;
  }

  auto& logical_get = scans[0].get;
  if (!logical_get.function.set_scan_order) {
    return nullptr;
  }

  column_index = logical_get.GetColumnIndex(pushed_column.probe_column_index);
  return logical_get;
}

bool RowGroupPruner::OrderScan(ClientContext& context, LogicalOperator& groups,
                               const BoundColumnRefExpression& key,
                               OrderType order_type, OrderByNullType null_order,
                               const idx_t limit) {
  const auto& type = key.GetReturnType();
  if (!type.IsNumeric() && !type.IsTemporal() && type != LogicalType::VARCHAR) {
    return false;
  }
  ColumnIndex column_index;
  const auto scans = JoinFilterPushdownOptimizer::GetBoundFilterTargets(
    groups, key.Binding(), true);
  auto logical_get = FindOrderedScan(scans, column_index);
  StorageIndex storage_index;
  if (!logical_get || logical_get->row_group_order_options ||
      !logical_get->TryGetStorageIndex(column_index, storage_index)) {
    return false;
  }
  const auto returns_its_keys = ReturnsEveryGroup(groups) &&
                                ReadsRowsOf(groups, *logical_get) &&
                                TellGroupsApart(scans[0].columns[0], type) &&
                                ReturnsEveryRowItReads(*logical_get);
  const auto column_type = type == LogicalType::VARCHAR
                             ? OrderByColumnType::STRING
                             : OrderByColumnType::NUMERIC;
  const auto order_by = order_type == OrderType::ASCENDING
                          ? OrderByStatistics::MIN
                          : OrderByStatistics::MAX;
  auto options = std::make_unique<RowGroupOrderOptions>(
    storage_index, order_by, order_type, null_order, column_type,
    optional_idx(), 0, 0, false,
    returns_its_keys ? optional_idx(limit) : optional_idx());
  options->keeps_any_groups = true;
  options->cost_above = CostOfKeptRows(context, groups, *logical_get, limit);
  logical_get->SetScanOrder(context, std::move(options));
  return true;
}

namespace {

constexpr idx_t SAMPLED_ROW_GROUPS = 128;

class KeyStatistics {
 public:
  KeyStatistics(const std::vector<PartitionStatistics>& row_groups,
                const StorageIndex& storage_index) {
    const auto step = row_groups.size() / SAMPLED_ROW_GROUPS + 1;
    ranges.reserve(row_groups.size() / step + 1);
    for (idx_t i = 0; i < row_groups.size(); i += step) {
      const auto count = static_cast<double>(row_groups[i].count);
      const auto& access = row_groups[i].partition_row_group;
      const auto stats = access ? access->GetColumnStatistics(storage_index)
                                : optionally_owned_ptr<const BaseStatistics>();
      rows += count;
      if (!stats) {
        unknown_rows += count;
        continue;
      }
      const auto min = RowGroupOrderKeys::Get(*stats, OrderByStatistics::MIN,
                                              OrderType::ASCENDING, NULLS);
      if (RowGroupOrderKeys::IsNull(min, NULLS)) {
        null_rows += count;
        continue;
      }
      const auto max = RowGroupOrderKeys::Get(*stats, OrderByStatistics::MAX,
                                              OrderType::ASCENDING, NULLS);
      ranges.push_back(
        {Position(min), Position(max), count, stats->CanHaveNull()});
    }
  }

  OrderType CheaperEnd(const double needed_part,
                       const double part_read_at_once) const {
    static constexpr idx_t EXTRA_AGAINST_STORED_ORDER = 15;
    static constexpr double COST_OF_LARGEST = 1.5;
    idx_t rises = 0;
    idx_t falls = 0;
    for (idx_t i = 1; i < ranges.size(); i++) {
      rises += ranges[i - 1].first < ranges[i].first;
      falls += ranges[i].first < ranges[i - 1].first;
    }
    const auto read_at_once = LossyNumericCast<idx_t>(
      std::ceil(part_read_at_once * static_cast<double>(ranges.size())));
    const auto cost = [&](const OrderType order_type,
                          const bool is_against_stored_order) {
      const auto row_groups = RowGroupsToRead(order_type, needed_part);
      const auto extra =
        is_against_stored_order
          ? EXTRA_AGAINST_STORED_ORDER * std::min(row_groups, read_at_once)
          : 0;
      return static_cast<double>(row_groups + extra);
    };
    const auto smallest = cost(OrderType::ASCENDING, falls > 2 * rises);
    const auto largest = cost(OrderType::DESCENDING, rises > 2 * falls);
    return COST_OF_LARGEST * largest < smallest ? OrderType::DESCENDING
                                                : OrderType::ASCENDING;
  }

  double PartRead(const OrderModifiers& order, const double needed_part) const {
    auto ordered = RangesFrom(order.order_type);
    absl::c_sort(ordered, [](const KeyRange& l, const KeyRange& r) {
      return l.last < r.last;
    });
    double covered = 0;
    const auto bound = absl::c_find_if(ordered, [&](const KeyRange& range) {
      covered += range.rows;
      return covered >= needed_part * rows;
    });
    if (bound == ordered.end()) {
      return 1;
    }
    const auto reads_nulls = order.null_type == OrderByNullType::NULLS_FIRST;
    auto read = unknown_rows + (reads_nulls ? null_rows : 0);
    for (const auto& range : ordered) {
      read += range.first <= bound->last || (reads_nulls && range.has_null)
                ? range.rows
                : 0;
    }
    return read / rows;
  }

 private:
  static constexpr auto NULLS = OrderByNullType::NULLS_LAST;

  struct KeyRange {
    absl::uint128 first;
    absl::uint128 last;
    double rows;
    bool has_null;

    double RowsBefore(const absl::uint128 key) const {
      return key < last ? rows * static_cast<double>(key - first) /
                            static_cast<double>(last - first)
                        : rows;
    }
  };

  static absl::uint128 Position(const RowGroupOrderKey& key) {
    return absl::MakeUint128(key.words[0], key.words[1]);
  }

  std::vector<KeyRange> RangesFrom(const OrderType order_type) const {
    auto result = ranges;
    if (order_type == OrderType::DESCENDING) {
      for (auto& range : result) {
        range.first = ~std::exchange(range.last, ~range.first);
      }
    }
    return result;
  }

  idx_t RowGroupsToRead(const OrderType order_type,
                        const double needed_part) const {
    auto ordered = RangesFrom(order_type);
    absl::c_sort(ordered, [](const KeyRange& l, const KeyRange& r) {
      return l.first < r.first;
    });
    const auto needed_rows = needed_part * rows;
    const auto unneeded =
      absl::c_partition_point(ordered, [&](const KeyRange& range) {
        double before = 0;
        for (auto other = ordered.begin();
             before < needed_rows && other->first < range.first; ++other) {
          before += other->RowsBefore(range.first);
        }
        return before < needed_rows;
      });
    return NumericCast<idx_t>(unneeded - ordered.begin());
  }

  std::vector<KeyRange> ranges;
  double rows = 0;
  double null_rows = 0;
  double unknown_rows = 0;
};

struct SampledRowGroups {
  std::vector<PartitionStatistics> listed;
  idx_t count;
};

SampledRowGroups SampleRowGroups(ClientContext& context,
                                 const LogicalGet& scan) {
  const auto table =
    scan.function.cardinality
      ? scan.function.cardinality(context, scan.bind_data.get())
      : nullptr;
  const auto rows = table && table->has_estimated_cardinality
                      ? table->estimated_cardinality
                      : 0;
  GetPartitionStatsInput input(scan.function, scan.bind_data.get());
  input.row_groups = true;
  input.step = rows / (SAMPLED_ROW_GROUPS * DEFAULT_ROW_GROUP_SIZE) + 1;
  auto listed = scan.function.get_partition_stats(context, input);
  const auto listed_rows = absl::c_accumulate(
    listed, idx_t(0), [](const idx_t sum, const PartitionStatistics& stats) {
      return sum + stats.count;
    });
  const auto count =
    listed_rows == 0
      ? listed.size()
      : listed.size() * std::max(rows, listed_rows) / listed_rows;
  return {std::move(listed), count};
}

}  // namespace

optional_ptr<LogicalGet> RowGroupPruner::FindGroupScan(
  LogicalOperator& groups, const ColumnBinding& key, const LogicalType& type,
  StorageIndex& storage_index) {
  if (!type.IsNumeric() && !type.IsTemporal() && type != LogicalType::VARCHAR) {
    return nullptr;
  }
  ColumnIndex column_index;
  const auto scan = FindOrderedScan(
    JoinFilterPushdownOptimizer::GetBoundFilterTargets(groups, key, true),
    column_index);
  if (!scan || !scan->function.get_partition_stats ||
      !scan->TryGetStorageIndex(column_index, storage_index)) {
    return nullptr;
  }
  return scan;
}

GroupLimitOrder RowGroupPruner::FindGroupLimitOrder(ClientContext& context,
                                                    LogicalAggregate& aggregate,
                                                    const double needed_part) {
  const auto threads = TaskScheduler::QueryThreads(context);
  std::vector<std::pair<optional_ptr<LogicalGet>, SampledRowGroups>> scans;
  GroupLimitOrder best;
  const auto reads_more_than_needed = [&] {
    static constexpr double SPARE_ROW_GROUPS = 2;
    const auto row_groups =
      static_cast<double>(std::min(best.row_groups, SAMPLED_ROW_GROUPS));
    return best.row_groups == 0 ||
           (best.part_read - needed_part) * row_groups > SPARE_ROW_GROUPS;
  };
  for (idx_t group = 0;
       group < aggregate.groups.size() && reads_more_than_needed(); group++) {
    StorageIndex storage_index;
    const auto scan = FindGroupScan(
      aggregate, ColumnBinding(aggregate.group_index, ProjectionIndex(group)),
      aggregate.groups[group]->GetReturnType(), storage_index);
    if (!scan) {
      continue;
    }
    auto known = absl::c_find_if(
      scans, [&](const auto& entry) { return entry.first == scan; });
    if (known == scans.end()) {
      known = scans.emplace(known, scan, SampleRowGroups(context, *scan));
    }
    const auto& row_groups = known->second;
    const KeyStatistics statistics(row_groups.listed, storage_index);
    const auto part_read_at_once =
      static_cast<double>(threads) /
      static_cast<double>(std::max(row_groups.count, threads));
    const OrderModifiers modifiers(
      statistics.CheaperEnd(needed_part, part_read_at_once),
      OrderByNullType::NULLS_LAST);
    const auto part_read = statistics.PartRead(modifiers, needed_part);
    if (best.row_groups == 0 || part_read < best.part_read) {
      best = {group, modifiers, part_read, row_groups.count};
    }
  }
  return best;
}

double RowGroupPruner::EstimatePartRead(ClientContext& context,
                                        LogicalOperator& groups,
                                        const ColumnBinding& key,
                                        const LogicalType& type,
                                        const OrderModifiers& modifiers,
                                        const double needed_part) {
  StorageIndex storage_index;
  const auto scan = FindGroupScan(groups, key, type, storage_index);
  if (!scan) {
    return 1;
  }
  return KeyStatistics(SampleRowGroups(context, *scan).listed, storage_index)
    .PartRead(modifiers, needed_part);
}

std::unique_ptr<RowGroupOrderOptions>
RowGroupPruner::CreateRowGroupReordererOptions(
  const optional_idx row_limit, const optional_idx row_offset,
  const optional_idx group_limit, const BoundOrderByNode& primary_order,
  const LogicalGet& logical_get, const StorageIndex& storage_index,
  LogicalLimit& logical_limit, const bool single_order_key,
  const bool push_limit) const {
  const auto& colref =
    downCast<BoundColumnRefExpression>(*primary_order.expression);
  const auto column_type = colref.GetReturnType() == LogicalType::VARCHAR
                             ? OrderByColumnType::STRING
                             : OrderByColumnType::NUMERIC;
  const auto order_type = primary_order.type;
  const auto null_order = primary_order.null_order;
  const auto order_by = order_type == OrderType::ASCENDING
                          ? OrderByStatistics::MIN
                          : OrderByStatistics::MAX;
  optional_idx combined_limit = row_limit.IsValid() && row_offset.IsValid()
                                  ? row_limit.GetIndex() + row_offset.GetIndex()
                                  : optional_idx();

  if (row_offset.IsValid() && row_offset.GetIndex() > 0 &&
      !logical_get.table_filters.HasFilters() &&
      logical_get.function.get_partition_stats) {
    // Try to prune with offset
    GetPartitionStatsInput input(logical_get.function,
                                 logical_get.bind_data.get());
    input.row_groups = true;
    auto partition_stats =
      logical_get.function.get_partition_stats(context, input);

    if (!partition_stats.empty()) {
      auto offset_puning_result = RowGroupReorderer::GetOffsetAfterPruning(
        order_by, order_type, null_order, storage_index, row_offset.GetIndex(),
        single_order_key, partition_stats);
      if (offset_puning_result.pruned_row_group_count > 0 ||
          offset_puning_result.leading_null_group_offset > 0) {
        // We can prune row groups and/or reduce the offset by consuming
        // definite NULL-only groups
        logical_limit.offset_val = BoundLimitNode::ConstantValue(
          NumericCast<int64_t>(offset_puning_result.offset_remainder));

        if (combined_limit.IsValid()) {
          combined_limit =
            row_limit.GetIndex() + offset_puning_result.offset_remainder;
        }

        return std::make_unique<RowGroupOrderOptions>(
          storage_index, order_by, order_type, null_order, column_type,
          combined_limit, offset_puning_result.pruned_row_group_count,
          offset_puning_result.leading_null_group_offset, single_order_key);
      }
    }
  }
  // Only sort row groups by primary order column and prune with limit if set
  std::shared_ptr<const Expression> limit_expression;
  std::shared_ptr<const Expression> offset_expression;
  const auto& limit_val = logical_limit.limit_val;
  const auto& offset_val = logical_limit.offset_val;
  const auto is_value = [](const BoundLimitNode& node) {
    return node.Type() == LimitNodeType::CONSTANT_VALUE ||
           node.Type() == LimitNodeType::EXPRESSION_VALUE;
  };
  if (push_limit && is_value(limit_val) &&
      (is_value(offset_val) || offset_val.Type() == LimitNodeType::UNSET) &&
      (limit_val.Type() == LimitNodeType::EXPRESSION_VALUE ||
       offset_val.Type() == LimitNodeType::EXPRESSION_VALUE)) {
    limit_expression = LimitNodeExpression(limit_val);
    if (offset_val.Type() != LimitNodeType::UNSET) {
      offset_expression = LimitNodeExpression(offset_val);
    }
  }
  return std::make_unique<RowGroupOrderOptions>(
    storage_index, order_by, order_type, null_order, column_type,
    combined_limit, NumericCast<uint64_t>(0), NumericCast<uint64_t>(0),
    single_order_key, group_limit, std::move(limit_expression),
    std::move(offset_expression));
}

}  // namespace duckdb
