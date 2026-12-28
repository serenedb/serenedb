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

#include "server/execution/aggregate/hash_aggregate.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/aggregate/distinct_aggregate_data.hpp"
#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/aggregate/group_top_n_table.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/execution/pipeline/finish_event.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/pipeline/pipeline_event.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/aggregate/algebraic/functions.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/nested/functions.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

HashAggregateGroupingData::HashAggregateGroupingData(
  GroupingSet& grouping_set_p,
  const GroupedAggregateData& grouped_aggregate_data,
  std::unique_ptr<DistinctAggregateCollectionInfo>& info,
  TupleDataValidityType group_validity, TupleDataValidityType distinct_validity)
  : table_data(std::in_place_type<RadixPartitionedHashTable>, grouping_set_p,
               grouped_aggregate_data, group_validity) {
  if (info) {
    auto nested_validity =
      group_validity == TupleDataValidityType::CANNOT_HAVE_NULL_VALUES &&
          distinct_validity == TupleDataValidityType::CANNOT_HAVE_NULL_VALUES
        ? TupleDataValidityType::CANNOT_HAVE_NULL_VALUES
        : TupleDataValidityType::CAN_HAVE_NULL_VALUES;
    distinct_data = std::make_unique<DistinctAggregateData>(
      *info, grouping_set_p, &grouped_aggregate_data.groups, nested_validity);
  }
}

bool HashAggregateGroupingData::HasDistinct() const {
  return distinct_data != nullptr;
}

HashAggregateGroupingGlobalState::HashAggregateGroupingGlobalState(
  const HashAggregateGroupingData& data, ClientContext& context,
  const AggregateInput& input) {
  table_state = data.Visit([&](const auto& table) {
    return table.GetGlobalSinkState(context, input);
  });
  if (data.HasDistinct()) {
    distinct_state = std::make_unique<DistinctAggregateState>(
      *data.distinct_data, context, input);
  }
}

HashAggregateGroupingLocalState::HashAggregateGroupingLocalState(
  const PhysicalHashAggregate& op, const HashAggregateGroupingData& data,
  ExecutionContext& context) {
  table_state = data.Visit(
    [&](const auto& table) { return table.GetLocalSinkState(context); });
  if (!data.HasDistinct()) {
    return;
  }
  auto& distinct_data = *data.distinct_data;

  auto& distinct_indices = op.distinct_collection_info->Indices();
  D_ASSERT(!distinct_indices.empty());

  distinct_states.resize(op.distinct_collection_info->aggregates.size());
  auto& table_map = op.distinct_collection_info->table_map;

  for (auto& idx : distinct_indices) {
    idx_t table_idx = table_map[idx];
    auto& radix_table = distinct_data.radix_tables[table_idx];
    if (radix_table == nullptr) {
      // This aggregate has identical input as another aggregate, so no table is
      // created for it
      continue;
    }
    // Initialize the states of the radix tables used for the distinct
    // aggregates
    distinct_states[table_idx] = radix_table->GetLocalSinkState(context);
  }
}

static std::vector<LogicalType> CreateGroupChunkTypes(
  std::span<std::unique_ptr<Expression>> groups) {
  std::set<idx_t> group_indices;

  if (groups.empty()) {
    return {};
  }

  for (auto& group : groups) {
    D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
    auto& bound_ref = downCast<BoundReferenceExpression>(*group);
    group_indices.insert(bound_ref.Index());
  }
  idx_t highest_index = *group_indices.rbegin();
  std::vector<LogicalType> types(highest_index + 1, LogicalType::SQLNULL);
  for (auto& group : groups) {
    auto& bound_ref = downCast<BoundReferenceExpression>(*group);
    types[bound_ref.Index()] = bound_ref.GetReturnType();
  }
  return types;
}

bool PhysicalHashAggregate::CanSkipRegularSink() const {
  if (!filter_indexes.empty()) {
    // If we have filters, we can't skip the regular sink, because we might lose
    // groups otherwise.
    return false;
  }
  if (grouped_aggregate_data.aggregates.empty()) {
    // When there are no aggregates, we have to add to the main ht right away
    return false;
  }
  if (!non_distinct_filter.empty()) {
    return false;
  }
  return true;
}

PhysicalHashAggregate::PhysicalHashAggregate(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> expressions,
  idx_t estimated_cardinality)
  : PhysicalHashAggregate(physical_plan, context, std::move(types),
                          std::move(expressions), {}, estimated_cardinality) {}

PhysicalHashAggregate::PhysicalHashAggregate(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> expressions,
  std::vector<std::unique_ptr<Expression>> groups_p,
  idx_t estimated_cardinality)
  : PhysicalHashAggregate(physical_plan, context, std::move(types),
                          std::move(expressions), std::move(groups_p), {}, {},
                          estimated_cardinality,
                          TupleDataValidityType::CAN_HAVE_NULL_VALUES,
                          TupleDataValidityType::CAN_HAVE_NULL_VALUES) {}

PhysicalHashAggregate::PhysicalHashAggregate(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> expressions,
  std::vector<std::unique_ptr<Expression>> groups_p,
  std::vector<GroupingSet> grouping_sets_p,
  std::vector<std::vector<ProjectionIndex>> grouping_functions_p,
  idx_t estimated_cardinality, TupleDataValidityType group_validity,
  TupleDataValidityType distinct_validity)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::HASH_GROUP_BY,
                     std::move(types), estimated_cardinality),
    grouping_sets(std::move(grouping_sets_p)) {
  // get a list of all aggregates to be computed
  const idx_t group_count = groups_p.size();
  if (grouping_sets.empty()) {
    GroupingSet set;
    for (idx_t i = 0; i < group_count; i++) {
      set.insert(ProjectionIndex(i));
    }
    grouping_sets.push_back(std::move(set));
  }
  input_group_types = CreateGroupChunkTypes(groups_p);

  grouped_aggregate_data.InitializeGroupby(std::move(groups_p),
                                           std::move(expressions),
                                           std::move(grouping_functions_p));

  auto& aggregates = grouped_aggregate_data.aggregates;
  // filter_indexes must be pre-built, not lazily instantiated in parallel...
  // Because everything that lives in this class should be read-only at
  // execution time
  idx_t aggregate_input_idx = 0;
  for (idx_t i = 0; i < aggregates.size(); i++) {
    auto& aggregate = aggregates[i];
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    aggregate_input_idx += aggr.GetChildren().size();
    if (aggr.GetAggregateType() == AggregateType::DISTINCT) {
      distinct_filter.push_back(i);
    } else if (aggr.GetAggregateType() == AggregateType::NON_DISTINCT) {
      non_distinct_filter.push_back(i);
    } else {  // LCOV_EXCL_START
      throw NotImplementedException(
        "AggregateType not implemented in PhysicalHashAggregate");
    }  // LCOV_EXCL_STOP
  }

  for (idx_t i = 0; i < aggregates.size(); i++) {
    auto& aggregate = aggregates[i];
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    if (aggr.GetFilter()) {
      auto& filter_ref = *aggr.GetFilter();
      auto& bound_ref_expr = downCast<BoundReferenceExpression>(filter_ref);
      if (!filter_indexes.count(filter_ref)) {
        // Replace the bound reference expression's index with the corresponding
        // index of the payload chunk
        filter_indexes[filter_ref] = bound_ref_expr.Index();
        bound_ref_expr.IndexMutable() = aggregate_input_idx;
      }
      aggregate_input_idx++;
    }
  }

  distinct_collection_info =
    DistinctAggregateCollectionInfo::Create(grouped_aggregate_data.aggregates);

  for (idx_t i = 0; i < grouping_sets.size(); i++) {
    groupings.emplace_back(grouping_sets[i], grouped_aggregate_data,
                           distinct_collection_info, group_validity,
                           distinct_validity);
  }
}

static bool KnowsRows(ClientContext& context, const PhysicalOperator& op) {
  if (op.type == PhysicalOperatorType::PROJECTION) {
    return KnowsRows(context, op.children[0]);
  }
  if (op.type != PhysicalOperatorType::TABLE_SCAN) {
    return false;
  }
  const auto& scan = downCast<PhysicalTableScan>(op);
  const auto table =
    scan.function.cardinality
      ? scan.function.cardinality(context, scan.bind_data.get())
      : nullptr;
  return table && table->has_max_cardinality &&
         scan.estimated_cardinality >= table->max_cardinality;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
static constexpr idx_t FIRST_JUDGED_ROWS = 4 * STANDARD_VECTOR_SIZE;

class HashAggregateGlobalSinkState : public GlobalSinkState {
 public:
  HashAggregateGlobalSinkState(const PhysicalHashAggregate& op,
                               ClientContext& context)
    : op(op) {
    AggregateInput input{
      .rows = op.InputCardinality(),
      .tables = op.groupings.size(),
      .knows_rows = !op.children.empty() && KnowsRows(context, op.children[0])};
    for (const auto& grouping : op.groupings) {
      input.tables +=
        grouping.HasDistinct() ? grouping.distinct_data->TableCount() : 0;
    }
    grouping_states.reserve(op.groupings.size());
    for (const auto& grouping : op.groupings) {
      grouping_states.emplace_back(grouping, context, input);
    }
    std::vector<LogicalType> filter_types;
    for (auto& aggr : op.grouped_aggregate_data.aggregates) {
      auto& aggregate = downCast<BoundAggregateExpression>(*aggr);
      for (auto& child : aggregate.GetChildren()) {
        payload_types.push_back(child->GetReturnType());
      }
      if (aggregate.GetFilter()) {
        filter_types.push_back(aggregate.GetFilter()->GetReturnType());
      }
    }
    payload_types.reserve(payload_types.size() + filter_types.size());
    payload_types.insert(payload_types.end(), filter_types.begin(),
                         filter_types.end());
    if (op.counted_scan) {
      read = Read::TRIAL;
      op.counted_scan->live_windows = 0;
    }
  }
  ~HashAggregateGlobalSinkState() override {
    if (op.counted_scan) {
      op.counted_scan->counts.reset();
    }
  }

  enum class Read : uint8_t {
    TRIAL,
    COUNTS,
    WINNERS,
    EVERYTHING,
  };

  bool StopsTrial() const {
    return read == Read::TRIAL &&
           has_many_groups.load(std::memory_order_relaxed);
  }

  Read read = Read::EVERYTHING;
  std::atomic<bool> has_many_groups{false};
  std::atomic<idx_t> judged_rows{0};
  std::atomic<idx_t> judged_groups{0};
  std::atomic<idx_t> judged_rows_in_top{0};
  //! Whether or not the aggregate is finished
  bool finished = false;
  const PhysicalHashAggregate& op;
  std::vector<HashAggregateGroupingGlobalState> grouping_states;
  std::vector<LogicalType> payload_types;

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override {
    ResetForThreads(context, TaskScheduler::QueryThreads(context));
  }

  void ForEachTable(const auto& func) {
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      auto& grouping = op.groupings[grouping_idx];
      auto& grouping_state = grouping_states[grouping_idx];
      grouping.Visit(
        [&](const auto& table) { func(table, *grouping_state.table_state); });
      if (!grouping.HasDistinct()) {
        continue;
      }
      auto& distinct_data = *grouping.distinct_data;
      auto& distinct_state = *grouping_state.distinct_state;
      for (idx_t table_idx = 0; table_idx < distinct_data.radix_tables.size();
           table_idx++) {
        auto& radix_table = distinct_data.radix_tables[table_idx];
        if (!radix_table) {
          continue;
        }
        func(*radix_table, *distinct_state.radix_states[table_idx]);
      }
    }
  }

  void ResetForThreads(ClientContext& context, idx_t thread_count) override {
    ForEachTable([&](const auto& table, GlobalSinkState& table_state) {
      table.ResetGlobalSinkState(context, table_state, thread_count);
    });
    finished = false;
    GlobalSinkState::Reset(context);
  }

  void AdjustRescheduledWorkers(ClientContext& context,
                                idx_t scheduled_workers) override {
    ForEachTable([&](const auto& table, GlobalSinkState& table_state) {
      table.AdjustScheduledWorkers(context, table_state, scheduled_workers);
    });
  }
};

class HashAggregateLocalSinkState : public LocalSinkState {
 public:
  HashAggregateLocalSinkState(const PhysicalHashAggregate& op,
                              ExecutionContext& context)
    : op(op) {
    auto& payload_types = op.grouped_aggregate_data.payload_types;
    if (!payload_types.empty()) {
      aggregate_input_chunk.InitializeEmpty(payload_types);
    }

    grouping_states.reserve(op.groupings.size());
    for (auto& grouping : op.groupings) {
      grouping_states.emplace_back(op, grouping, context);
    }
    // The filter set is only needed here for the distinct aggregates
    // the filtering of data for the regular aggregates is done within the
    // hashtable
    std::vector<AggregateObject> aggregate_objects;
    for (auto& aggregate : op.grouped_aggregate_data.aggregates) {
      auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
      aggregate_objects.emplace_back(&aggr);
    }

    filter_set.Initialize(context.client, aggregate_objects, payload_types);
  }

  const PhysicalHashAggregate& op;
  DataChunk aggregate_input_chunk;
  std::vector<HashAggregateGroupingLocalState> grouping_states;
  AggregateFilterDataSet filter_set;
  idx_t trial_chunks = 0;
  idx_t trial_rows = 0;
  idx_t next_judgement = FIRST_JUDGED_ROWS;
  RowsOfTop judged;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<HashAggregateGlobalSinkState>(gstate_p);
    // Sink repopulates every aggregate-input column by reference before use, so
    // we just clear it here. Use Reset() rather than SetChildCardinality(0):
    // the chunk may still hold non-flat (e.g. dictionary) references from a
    // previous iteration that SetChildCardinality cannot resize.
    aggregate_input_chunk.Reset();
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      auto& grouping = op.groupings[grouping_idx];
      auto& grouping_gstate = gstate.grouping_states[grouping_idx];
      auto& grouping_state = grouping_states[grouping_idx];
      grouping.Visit([&](const auto& table) {
        table.ResetLocalSinkState(context, *grouping_gstate.table_state,
                                  *grouping_state.table_state);
      });
      if (!grouping.HasDistinct()) {
        continue;
      }
      auto& distinct_data = *grouping.distinct_data;
      auto& distinct_gstate = *grouping_gstate.distinct_state;
      for (idx_t table_idx = 0; table_idx < distinct_data.radix_tables.size();
           table_idx++) {
        auto& radix_table = distinct_data.radix_tables[table_idx];
        if (!radix_table) {
          continue;
        }
        radix_table->ResetLocalSinkState(
          context, *distinct_gstate.radix_states[table_idx],
          *grouping_state.distinct_states[table_idx]);
      }
    }
  }
};

bool PhysicalHashAggregate::TryFuseTopN(ClientContext& context, idx_t offset) {
  auto& data = grouped_aggregate_data;
  D_ASSERT(data.group_limit.limit.GetIndex() != 0);
  D_ASSERT(groupings.size() == 1 && !groupings[0].HasDistinct());
  auto& grouping = groupings[0];
  if (!GroupTopNTable::Fits(context, data, grouping.Table().GetLayout())) {
    return false;
  }
  auto group_limit = data.group_limit;
  if (!group_limit.by_hash) {
    group_limit.columns = group_limit.KeyColumns(data.groups.size());
    group_limit.order = group_limit.KeyOrder(group_limit.columns.size());
  }
  if (!group_limit.needs_order) {
    data.group_limit = GroupLimit();
    data.group_limit.limit = group_limit.limit;
  }
  const auto group_validity = grouping.Table().group_validity;
  const auto is_sorted = GroupTopNTable::Sorts(context, data, group_limit);
  grouping.table_data.emplace<GroupTopNTable>(
    grouping_sets[0], data, group_validity, std::move(group_limit), is_sorted,
    is_sorted ? offset : 0);
  return true;
}

optional_ptr<PhysicalHashAggregate> PhysicalHashAggregate::GetLimitable(
  PhysicalOperator& plan) {
  auto& input = PhysicalProjection::InputOf(plan);
  if (input.type != PhysicalOperatorType::HASH_GROUP_BY) {
    return nullptr;
  }
  auto& aggregate = downCast<PhysicalHashAggregate>(input);
  auto& data = aggregate.grouped_aggregate_data;
  if (!GroupedAggregateData::CanLimitGroups(
        data.groups, data.aggregates, aggregate.grouping_sets,
        !data.GetGroupingFunctions().empty()) ||
      aggregate.groupings[0].ReturnsTopGroups()) {
    return nullptr;
  }
  return &aggregate;
}

static void CollectColumns(const Expression& expr,
                           std::vector<idx_t>& columns) {
  if (expr.GetExpressionType() == ExpressionType::BOUND_REF) {
    const auto column = downCast<BoundReferenceExpression>(expr).Index();
    if (!absl::c_linear_search(columns, column)) {
      columns.push_back(column);
    }
    return;
  }
  ExpressionIterator::EnumerateChildren(
    expr, [&](const Expression& child) { CollectColumns(child, columns); });
}

static void ReplaceColumns(
  std::unique_ptr<Expression>& expr,
  absl::FunctionRef<std::unique_ptr<Expression>(BoundReferenceExpression&)>
    replacement) {
  if (expr->GetExpressionType() == ExpressionType::BOUND_REF) {
    expr = replacement(downCast<BoundReferenceExpression>(*expr));
    return;
  }
  ExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<Expression>& child) {
      ReplaceColumns(child, replacement);
    });
}

static bool NeverFails(const BoundAggregateExpression& aggregate) {
  static constexpr std::array NAMES{
    CountStarFun::Name, CountFun::Name,  SumNoOverflowFun::Name,
    AnyValueFun::Name,  FirstFun::Name,  LastFun::Name,
    BoolAndFun::Name,   BoolOrFun::Name, ApproxCountDistinctFun::Name,
    StringAggFun::Name, ListFun::Name,
  };
  const auto& name = aggregate.Function().GetName();
  const auto& arguments = aggregate.GetChildren();
  if (name == MinFun::Name || name == MaxFun::Name) {
    return arguments.size() == 1;
  }
  if (name == SumFun::Name || name == AvgFun::Name) {
    const auto type = arguments[0]->GetReturnType().InternalType();
    return TypeIsNumeric(type) && GetTypeIdSize(type) <= sizeof(int64_t);
  }
  return absl::c_any_of(NAMES, [&](const auto* sure) { return name == sure; });
}

void PhysicalHashAggregate::TryCountFirst() {
  const auto& data = grouped_aggregate_data;
  const auto& limit = data.group_limit;
  if (limit.columns.size() != 1 || limit.columns[0] < data.groups.size() ||
      limit.order[0].order_type != OrderType::DESCENDING) {
    return;
  }
  const auto& ranked = downCast<BoundAggregateExpression>(
    *data.aggregates[limit.columns[0] - data.groups.size()]);
  if (ranked.Function().GetName() != CountStarFun::Name ||
      !ranked.GetChildren().empty() || ranked.GetFilter() ||
      !absl::c_all_of(data.aggregates, [](const auto& aggregate) {
        return NeverFails(downCast<BoundAggregateExpression>(*aggregate));
      })) {
    return;
  }
  irs::GroupKeys keys;
  for (const auto& group : data.groups) {
    keys.expressions.push_back(group->Copy());
    keys.types.push_back(group->GetReturnType());
  }
  const auto columns_of_keys = [&] {
    std::vector<idx_t> columns;
    for (const auto& group : keys.expressions) {
      CollectColumns(*group, columns);
    }
    return columns;
  };
  std::reference_wrapper<PhysicalOperator> input = children[0];
  while (input.get().type == PhysicalOperatorType::PROJECTION) {
    const auto& columns = downCast<PhysicalProjection>(input.get()).select_list;
    const auto read_by_keys = columns_of_keys();
    for (idx_t i = 0; i < columns.size(); i++) {
      if (columns[i]->IsVolatile() ||
          (columns[i]->CanThrow() && !absl::c_linear_search(read_by_keys, i))) {
        return;
      }
    }
    for (auto& group : keys.expressions) {
      ReplaceColumns(group, [&](BoundReferenceExpression& ref) {
        return columns[ref.Index()]->Copy();
      });
    }
    input = input.get().children[0];
  }
  if (input.get().type != PhysicalOperatorType::TABLE_SCAN) {
    return;
  }
  auto& scan = downCast<PhysicalTableScan>(input.get());
  if (scan.function.function != &sdb::connector::IResearchScanFunction) {
    return;
  }
  if (!scan.projection_ids.empty()) {
    for (auto& group : keys.expressions) {
      ReplaceColumns(group, [&](BoundReferenceExpression& ref) {
        return std::make_unique<BoundReferenceExpression>(
          ref.GetReturnType(), scan.projection_ids[ref.Index()]);
      });
    }
  }
  keys.columns = columns_of_keys();
  if (keys.columns.empty()) {
    return;
  }
  counted_scan = std::make_shared<irs::CountedScan>(std::move(keys));
  scan.counted_scan = counted_scan;
}

static optional_idx RecodedColumn(const Expression& expr) {
  const auto keeps_order = [](const LogicalType& type) {
    return TypeIsIntegral(type.InternalType()) ||
           type.id() == LogicalTypeId::VARCHAR;
  };
  const auto input = CMUtils::GetWrappedInput(expr);
  if (!input || input->GetExpressionType() != ExpressionType::BOUND_REF ||
      !keeps_order(expr.GetReturnType()) ||
      !keeps_order(input->GetReturnType())) {
    return optional_idx();
  }
  return downCast<BoundReferenceExpression>(*input).Index();
}

PhysicalHashAggregate::AggregateColumnSource
PhysicalHashAggregate::AggregateColumn(PhysicalOperator& plan, idx_t column) {
  AggregateColumnSource result;
  for (std::reference_wrapper<PhysicalOperator> node = plan;
       node.get().type == PhysicalOperatorType::PROJECTION;
       node = node.get().children[0].get()) {
    auto& expr = *downCast<PhysicalProjection>(node.get()).select_list[column];
    if (expr.GetExpressionType() == ExpressionType::BOUND_REF) {
      column = downCast<BoundReferenceExpression>(expr).Index();
      continue;
    }
    const auto source = RecodedColumn(expr);
    if (!source.IsValid()) {
      return AggregateColumnSource();
    }
    column = source.GetIndex();
    result.recoded = true;
  }
  result.column = column;
  return result;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
std::unique_ptr<GlobalSinkState> PhysicalHashAggregate::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<HashAggregateGlobalSinkState>(*this, context);
}

std::unique_ptr<LocalSinkState> PhysicalHashAggregate::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<HashAggregateLocalSinkState>(*this, context);
}

void PhysicalHashAggregate::SinkDistinctGrouping(ExecutionContext& context,
                                                 DataChunk& chunk,
                                                 OperatorSinkInput& input,
                                                 idx_t grouping_idx) const {
  auto& sink = downCast<HashAggregateLocalSinkState>(input.local_state);
  auto& global_sink =
    downCast<HashAggregateGlobalSinkState>(input.global_state);

  auto& grouping_gstate = global_sink.grouping_states[grouping_idx];
  auto& grouping_lstate = sink.grouping_states[grouping_idx];
  auto& distinct_info = *distinct_collection_info;

  auto& distinct_state = grouping_gstate.distinct_state;
  auto& distinct_data = groupings[grouping_idx].distinct_data;

  DataChunk empty_chunk;

  // Create an empty filter for Sink, since we don't need to update any
  // aggregate states here
  std::vector<idx_t> empty_filter;

  for (idx_t& idx : distinct_info.indices) {
    auto& aggregate = downCast<BoundAggregateExpression>(
      *grouped_aggregate_data.aggregates[idx]);

    D_ASSERT(distinct_info.table_map.count(idx));
    idx_t table_idx = distinct_info.table_map[idx];
    if (!distinct_data->radix_tables[table_idx]) {
      continue;
    }
    D_ASSERT(distinct_data->radix_tables[table_idx]);
    auto& radix_table = *distinct_data->radix_tables[table_idx];
    auto& radix_global_sink = *distinct_state->radix_states[table_idx];
    auto& radix_local_sink = *grouping_lstate.distinct_states[table_idx];

    InterruptState interrupt_state;
    OperatorSinkInput sink_input{radix_global_sink, radix_local_sink,
                                 interrupt_state};

    if (aggregate.GetFilter()) {
      DataChunk filter_chunk;
      auto& filtered_data = sink.filter_set.GetFilterData(idx);
      filter_chunk.InitializeEmpty(filtered_data.filtered_payload.GetTypes());

      // Add the filter Vector (BOOL)
      auto& filter_ref = *aggregate.GetFilter();
      auto it = filter_indexes.find(filter_ref);
      D_ASSERT(it != filter_indexes.end());
      D_ASSERT(it->second < chunk.data.size());
      auto& filter_bound_ref = downCast<BoundReferenceExpression>(filter_ref);
      filter_chunk.data[filter_bound_ref.Index()].Reference(
        chunk.data[it->second]);

      // We cant use the AggregateFilterData::ApplyFilter method, because the
      // chunk we need to apply the filter to also has the groups, and the
      // filtered_data.filtered_payload does not have those.
      SelectionVector sel_vec(STANDARD_VECTOR_SIZE);
      idx_t count =
        filtered_data.filter_executor.SelectExpression(filter_chunk, sel_vec);

      if (count == 0) {
        continue;
      }

      // Because the 'input' chunk needs to be re-used after this, we need to
      // create a duplicate of it, that we can apply the filter to
      DataChunk filtered_input;
      filtered_input.InitializeEmpty(chunk.GetTypes());

      for (idx_t group_idx = 0;
           group_idx < grouped_aggregate_data.groups.size(); group_idx++) {
        auto& group = grouped_aggregate_data.groups[group_idx];
        auto& bound_ref = downCast<BoundReferenceExpression>(*group);
        auto& col = filtered_input.data[bound_ref.Index()];
        col.Reference(chunk.data[bound_ref.Index()]);
        col.Slice(sel_vec, count);
      }
      for (idx_t child_idx = 0; child_idx < aggregate.GetChildren().size();
           child_idx++) {
        auto& child = aggregate.GetChildren()[child_idx];
        auto& bound_ref = downCast<BoundReferenceExpression>(*child);
        auto& col = filtered_input.data[bound_ref.Index()];
        col.Reference(chunk.data[bound_ref.Index()]);
        col.Slice(sel_vec, count);
      }

      radix_table.Sink(context, filtered_input, sink_input, empty_chunk,
                       empty_filter);
    } else {
      radix_table.Sink(context, chunk, sink_input, empty_chunk, empty_filter);
    }
  }
}

void PhysicalHashAggregate::SinkDistinct(ExecutionContext& context,
                                         DataChunk& chunk,
                                         OperatorSinkInput& input) const {
  for (idx_t i = 0; i < groupings.size(); i++) {
    SinkDistinctGrouping(context, chunk, input, i);
  }
}

static bool IsColumn(const std::unique_ptr<Expression>& expr) {
  const auto recoded = CMUtils::GetWrappedInput(*expr);
  return (recoded ? *recoded : *expr).GetExpressionType() ==
         ExpressionType::BOUND_REF;
}

static bool CountsFirst(ExecutionContext& context,
                        const PhysicalHashAggregate& op,
                        HashAggregateGlobalSinkState& gstate,
                        HashAggregateLocalSinkState& lstate) {
  static constexpr double MOST_READ = 0.25;
  static constexpr double ROWS_READ_FOR_ONE_GROUPED = 4;
  const auto& table =
    std::get<RadixPartitionedHashTable>(op.groupings[0].table_data);
  const auto& table_gstate = *gstate.grouping_states[0].table_state;
  const auto& table_lstate = *lstate.grouping_states[0].table_state;
  const auto threads = context.pipeline->GetScheduledThreads().GetIndex();
  const auto rows = static_cast<double>(lstate.trial_rows);
  const auto rows_read =
    static_cast<double>(lstate.trial_chunks * STANDARD_VECTOR_SIZE);
  const auto part_of_thread =
    static_cast<double>(lstate.trial_chunks) /
    static_cast<double>(op.counted_scan->live_windows);
  const auto part_read = static_cast<double>(threads) * part_of_thread;
  if (part_read >= MOST_READ ||
      part_read * rows_read > ROWS_READ_FOR_ONE_GROUPED * rows ||
      !table.HasManyRareGroups(table_gstate, table_lstate,
                               rows / part_of_thread)) {
    return false;
  }
  const auto top = table.CountRowsOfTop(table_gstate, table_lstate);
  auto before = std::exchange(lstate.judged, top);
  if (before.rows_before != top.rows_before) {
    before = {};
  }
  const auto judged = gstate.judged_rows += top.rows - before.rows;
  const auto groups = gstate.judged_groups += top.groups - before.groups;
  const auto in_top = gstate.judged_rows_in_top += top.in_top - before.in_top;
  const auto most_in_top =
    absl::c_all_of(op.counted_scan->keys.expressions, IsColumn) ? judged / 2
                                                                : groups;
  return 2 * judged >= threads * FIRST_JUDGED_ROWS && in_top <= most_in_top;
}

SinkResultType PhysicalHashAggregate::Sink(ExecutionContext& context,
                                           DataChunk& chunk,
                                           OperatorSinkInput& input) const {
  auto& local_state = downCast<HashAggregateLocalSinkState>(input.local_state);
  auto& global_state =
    downCast<HashAggregateGlobalSinkState>(input.global_state);
  if (global_state.StopsTrial()) {
    return SinkResultType::FINISHED;
  }

  if (distinct_collection_info) {
    SinkDistinct(context, chunk, input);
  }

  if (CanSkipRegularSink()) {
    return SinkResultType::NEED_MORE_INPUT;
  }

  DataChunk& aggregate_input_chunk = local_state.aggregate_input_chunk;
  auto& aggregates = grouped_aggregate_data.aggregates;
  idx_t aggregate_input_idx = 0;

  // Populate the aggregate child vectors
  for (auto& aggregate : aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    for (auto& child_expr : aggr.GetChildren()) {
      D_ASSERT(child_expr->GetExpressionType() == ExpressionType::BOUND_REF);
      auto& bound_ref_expr = downCast<BoundReferenceExpression>(*child_expr);
      D_ASSERT(bound_ref_expr.Index() < chunk.data.size());
      aggregate_input_chunk.data[aggregate_input_idx++].Reference(
        chunk.data[bound_ref_expr.Index()]);
    }
  }
  // Populate the filter vectors
  for (auto& aggregate : aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggregate);
    if (aggr.GetFilter()) {
      auto it = filter_indexes.find(*aggr.GetFilter());
      D_ASSERT(it != filter_indexes.end());
      D_ASSERT(it->second < chunk.data.size());
      aggregate_input_chunk.data[aggregate_input_idx++].Reference(
        chunk.data[it->second]);
    }
  }

  aggregate_input_chunk.SetChildCardinality(chunk.size());
  aggregate_input_chunk.Verify();

  // For every grouping set there is one radix_table
  auto result = SinkResultType::FINISHED;
  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping_global_state = global_state.grouping_states[i];
    auto& grouping_local_state = local_state.grouping_states[i];
    InterruptState interrupt_state;
    OperatorSinkInput sink_input{*grouping_global_state.table_state,
                                 *grouping_local_state.table_state,
                                 interrupt_state};

    const auto table_result = groupings[i].Visit([&](const auto& table) {
      return table.Sink(context, chunk, sink_input, aggregate_input_chunk,
                        non_distinct_filter);
    });
    if (table_result != SinkResultType::FINISHED) {
      result = table_result;
    }
  }

  if (global_state.read == HashAggregateGlobalSinkState::Read::TRIAL) {
    local_state.trial_chunks++;
    local_state.trial_rows += chunk.size();
    if (local_state.trial_rows >= local_state.next_judgement) {
      local_state.next_judgement = 2 * local_state.trial_rows;
      if (CountsFirst(context, *this, global_state, local_state)) {
        global_state.has_many_groups.store(true, std::memory_order_relaxed);
        context.pipeline->StopClaiming();
      }
    }
  }
  return result;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
void PhysicalHashAggregate::CombineDistinct(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& global_sink =
    downCast<HashAggregateGlobalSinkState>(input.global_state);
  auto& sink = downCast<HashAggregateLocalSinkState>(input.local_state);

  if (!distinct_collection_info) {
    return;
  }
  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping_gstate = global_sink.grouping_states[i];
    auto& grouping_lstate = sink.grouping_states[i];

    auto& distinct_data = groupings[i].distinct_data;
    auto& distinct_state = grouping_gstate.distinct_state;

    const auto table_count = distinct_data->radix_tables.size();
    for (idx_t table_idx = 0; table_idx < table_count; table_idx++) {
      if (!distinct_data->radix_tables[table_idx]) {
        continue;
      }
      auto& radix_table = *distinct_data->radix_tables[table_idx];
      auto& radix_global_sink = *distinct_state->radix_states[table_idx];
      auto& radix_local_sink = *grouping_lstate.distinct_states[table_idx];

      radix_table.Combine(context, radix_global_sink, radix_local_sink);
    }
  }
}

SinkCombineResultType PhysicalHashAggregate::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(input.global_state);
  auto& llstate = downCast<HashAggregateLocalSinkState>(input.local_state);
  if (gstate.StopsTrial() ||
      gstate.read == HashAggregateGlobalSinkState::Read::COUNTS) {
    return SinkCombineResultType::FINISHED;
  }
  if (gstate.read == HashAggregateGlobalSinkState::Read::WINNERS) {
    counted_scan->counts->AddGroups(RadixPartitionedHashTable::AddedGroups(
      *llstate.grouping_states[0].table_state));
  }

  OperatorSinkCombineInput combine_distinct_input{gstate, llstate,
                                                  input.interrupt_state};
  CombineDistinct(context, combine_distinct_input);

  if (CanSkipRegularSink()) {
    return SinkCombineResultType::FINISHED;
  }
  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping_gstate = gstate.grouping_states[i];
    auto& grouping_lstate = llstate.grouping_states[i];

    groupings[i].Visit([&](const auto& table) {
      table.Combine(context, *grouping_gstate.table_state,
                    *grouping_lstate.table_state);
    });
  }

  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
class HashAggregateFinalizeEvent : public BasePipelineEvent {
 public:
  //! "Regular" Finalize Event that is scheduled after combining the
  //! thread-local distinct HTs
  HashAggregateFinalizeEvent(ClientContext& context, Pipeline* pipeline_p,
                             const PhysicalHashAggregate& op_p,
                             HashAggregateGlobalSinkState& gstate_p)
    : BasePipelineEvent(*pipeline_p),
      context(context),
      op(op_p),
      gstate(gstate_p) {}

 public:
  void Schedule() override;

 private:
  ClientContext& context;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;
};

class HashAggregateFinalizeTask : public ExecutorTask {
 public:
  HashAggregateFinalizeTask(ClientContext& context, Pipeline& pipeline,
                            std::shared_ptr<Event> event_p,
                            const PhysicalHashAggregate& op,
                            HashAggregateGlobalSinkState& state_p)
    : ExecutorTask(pipeline.executor, std::move(event_p)),
      context(context),
      pipeline(pipeline),
      op(op),
      gstate(state_p) {}

 public:
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

  std::string TaskType() const override { return "HashAggregateFinalizeTask"; }

 private:
  ClientContext& context;
  Pipeline& pipeline;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;
};

void HashAggregateFinalizeEvent::Schedule() {
  std::vector<std::shared_ptr<Task>> tasks;
  tasks.push_back(std::make_unique<HashAggregateFinalizeTask>(
    context, *pipeline, shared_from_this(), op, gstate));
  D_ASSERT(!tasks.empty());
  SetTasks(std::move(tasks));
}

TaskExecutionResult HashAggregateFinalizeTask::ExecuteTask(
  TaskExecutionMode mode) {
  op.FinalizeInternal(pipeline, *event, context, gstate, false);
  D_ASSERT(!gstate.finished);
  gstate.finished = true;
  event->FinishTask();
  return TaskExecutionResult::TASK_FINISHED;
}

class HashAggregateDistinctFinalizeEvent : public BasePipelineEvent {
 public:
  //! Distinct Finalize Event that is scheduled if we have distinct aggregates
  HashAggregateDistinctFinalizeEvent(ClientContext& context,
                                     Pipeline& pipeline_p,
                                     const PhysicalHashAggregate& op_p,
                                     HashAggregateGlobalSinkState& gstate_p)
    : BasePipelineEvent(pipeline_p),
      context(context),
      op(op_p),
      gstate(gstate_p) {}

 public:
  void Schedule() override;
  void FinishEvent() override;

 private:
  idx_t CreateGlobalSources();

 private:
  ClientContext& context;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;

 public:
  //! The GlobalSourceStates for all the radix tables of the distinct aggregates
  std::vector<std::vector<std::unique_ptr<GlobalSourceState>>>
    global_source_states;
  //! Per grouping, per radix table: indexes of the distinct aggregates reading
  //! that table
  std::vector<std::vector<std::vector<idx_t>>> table_aggregate_indexes;
  //! Per grouping, per radix table: where each of those aggregates reads its
  //! input in the aggregate input chunk, in the same order as
  //! table_aggregate_indexes
  std::vector<std::vector<std::vector<idx_t>>> table_payload_indexes;
};

class HashAggregateDistinctFinalizeTask : public ExecutorTask {
 public:
  HashAggregateDistinctFinalizeTask(Pipeline& pipeline,
                                    std::shared_ptr<Event> event_p,
                                    const PhysicalHashAggregate& op,
                                    HashAggregateGlobalSinkState& state_p)
    : ExecutorTask(pipeline.executor, std::move(event_p)),
      pipeline(pipeline),
      op(op),
      gstate(state_p) {}

 public:
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

  std::string TaskType() const override {
    return "HashAggregateDistinctFinalizeTask";
  }

 private:
  TaskExecutionResult AggregateDistinctGrouping(const idx_t grouping_idx);

 private:
  Pipeline& pipeline;

  const PhysicalHashAggregate& op;
  HashAggregateGlobalSinkState& gstate;

  std::unique_ptr<LocalSinkState> local_sink_state;
  idx_t grouping_idx = 0;
  std::unique_ptr<LocalSourceState> radix_table_lstate;
  bool blocked = false;
  idx_t aggregation_idx = 0;
};

void HashAggregateDistinctFinalizeEvent::Schedule() {
  auto n_tasks = CreateGlobalSources();
  n_tasks = std::min<idx_t>(n_tasks, TaskScheduler::QueryThreads(context));
  std::vector<std::shared_ptr<Task>> tasks;
  for (idx_t i = 0; i < n_tasks; i++) {
    tasks.push_back(std::make_unique<HashAggregateDistinctFinalizeTask>(
      *pipeline, shared_from_this(), op, gstate));
  }
  SetTasks(std::move(tasks));
}

idx_t HashAggregateDistinctFinalizeEvent::CreateGlobalSources() {
  auto& aggregates = op.grouped_aggregate_data.aggregates;
  global_source_states.reserve(op.groupings.size());
  table_aggregate_indexes.reserve(op.groupings.size());
  table_payload_indexes.reserve(op.groupings.size());

  idx_t n_tasks = 0;
  for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
       grouping_idx++) {
    auto& grouping = op.groupings[grouping_idx];
    auto& distinct_state = *gstate.grouping_states[grouping_idx].distinct_state;
    auto& distinct_data = *grouping.distinct_data;

    std::vector<std::unique_ptr<GlobalSourceState>> aggregate_sources;
    aggregate_sources.reserve(aggregates.size());
    std::vector<std::vector<idx_t>> aggregate_indexes(
      distinct_data.radix_tables.size());
    std::vector<std::vector<idx_t>> payload_indexes(
      distinct_data.radix_tables.size());
    idx_t next_payload_index = 0;
    for (idx_t agg_idx = 0; agg_idx < aggregates.size(); agg_idx++) {
      auto& aggregate = aggregates[agg_idx];
      auto& aggr = downCast<BoundAggregateExpression>(*aggregate);

      const idx_t payload_index = next_payload_index;
      next_payload_index += aggr.GetChildren().size();

      if (!aggr.IsDistinct()) {
        aggregate_sources.push_back(nullptr);
        continue;
      }
      D_ASSERT(distinct_data.info.table_map.count(agg_idx));

      auto table_idx = distinct_data.info.table_map.at(agg_idx);
      auto& table_aggregates = aggregate_indexes[table_idx];
      table_aggregates.push_back(agg_idx);
      payload_indexes[table_idx].push_back(payload_index);
      if (table_aggregates.size() > 1) {
        aggregate_sources.push_back(nullptr);
        continue;
      }
      auto& radix_table_p = distinct_data.radix_tables[table_idx];
      n_tasks +=
        radix_table_p->MaxThreads(*distinct_state.radix_states[table_idx]);
      aggregate_sources.push_back(radix_table_p->GetGlobalSourceState(context));
    }
    global_source_states.push_back(std::move(aggregate_sources));
    table_aggregate_indexes.push_back(std::move(aggregate_indexes));
    table_payload_indexes.push_back(std::move(payload_indexes));
  }

  return std::max<idx_t>(n_tasks, 1);
}

void HashAggregateDistinctFinalizeEvent::FinishEvent() {
  // Now that everything is added to the main ht, we can actually finalize
  auto new_event = std::make_shared<HashAggregateFinalizeEvent>(
    context, pipeline.get(), op, gstate);
  this->InsertEvent(std::move(new_event));
}

TaskExecutionResult HashAggregateDistinctFinalizeTask::ExecuteTask(
  TaskExecutionMode mode) {
  for (; grouping_idx < op.groupings.size(); grouping_idx++) {
    auto res = AggregateDistinctGrouping(grouping_idx);
    if (res == TaskExecutionResult::TASK_BLOCKED) {
      return res;
    }
    D_ASSERT(res == TaskExecutionResult::TASK_FINISHED);
    aggregation_idx = 0;
    local_sink_state = nullptr;
  }
  event->FinishTask();
  return TaskExecutionResult::TASK_FINISHED;
}

TaskExecutionResult
HashAggregateDistinctFinalizeTask::AggregateDistinctGrouping(
  const idx_t grouping_idx) {
  D_ASSERT(op.distinct_collection_info);

  auto& grouping_data = op.groupings[grouping_idx];
  auto& grouping_state = gstate.grouping_states[grouping_idx];
  D_ASSERT(grouping_state.distinct_state);
  auto& distinct_state = *grouping_state.distinct_state;
  auto& distinct_data = *grouping_data.distinct_data;

  // Thread-local contexts
  ThreadContext thread_context(executor.context);
  ExecutionContext execution_context(executor.context, thread_context,
                                     &pipeline);

  // Sink state to sink into global HTs
  InterruptState interrupt_state(shared_from_this());
  auto& global_sink_state = *grouping_state.table_state;
  if (!local_sink_state) {
    local_sink_state = grouping_data.Visit([&](const auto& table) {
      return table.GetLocalSinkState(execution_context);
    });
  }
  OperatorSinkInput sink_input{global_sink_state, *local_sink_state,
                               interrupt_state};

  // Create a chunk that mimics the 'input' chunk in Sink, for storing the group
  // vectors
  DataChunk group_chunk;
  if (!op.input_group_types.empty()) {
    group_chunk.Initialize(executor.context, op.input_group_types);
  }

  const idx_t group_by_size = op.grouped_aggregate_data.groups.size();

  DataChunk aggregate_input_chunk;
  if (!gstate.payload_types.empty()) {
    aggregate_input_chunk.Initialize(executor.context, gstate.payload_types);
  }

  const auto& finalize_event =
    downCast<HashAggregateDistinctFinalizeEvent>(*event);

  auto& agg_idx = aggregation_idx;
  for (; agg_idx < op.grouped_aggregate_data.aggregates.size(); agg_idx++) {
    // If aggregate is not distinct, skip it
    if (!distinct_data.IsDistinct(agg_idx)) {
      continue;
    }

    // Distinct aggregates with equal inputs share a radix table. The first of
    // them owns the table and scans it once, sinking the distinct rows into
    // every aggregate that shares it. The others have no source state and are
    // fed by that scan.
    auto& global_source =
      finalize_event.global_source_states[grouping_idx][agg_idx];
    if (!global_source) {
      continue;
    }

    D_ASSERT(distinct_data.info.table_map.count(agg_idx));
    const auto& table_idx = distinct_data.info.table_map.at(agg_idx);
    auto& radix_table = distinct_data.radix_tables[table_idx];
    auto& aggregate_indexes =
      finalize_event.table_aggregate_indexes[grouping_idx][table_idx];
    auto& payload_indexes =
      finalize_event.table_payload_indexes[grouping_idx][table_idx];

    auto& sink = *distinct_state.radix_states[table_idx];
    if (!blocked) {
      radix_table_lstate = radix_table->GetLocalSourceState(execution_context);
    }
    auto& local_source = *radix_table_lstate;
    OperatorSourceInput source_input{*global_source, local_source,
                                     interrupt_state};

    // Create a duplicate of the output_chunk, because of multi-threading we
    // cant alter the original
    DataChunk output_chunk;
    output_chunk.Initialize(
      executor.context,
      distinct_state.distinct_output_chunks[table_idx]->GetTypes());

    auto& grouped_aggregate_data =
      *distinct_data.grouped_aggregate_data[table_idx];
    const idx_t child_count =
      grouped_aggregate_data.groups.size() - group_by_size;

    // Fetch all the data from the aggregate ht, and Sink it into the main ht
    while (true) {
      output_chunk.Reset();
      group_chunk.Reset();
      aggregate_input_chunk.Reset();

      auto res = radix_table->GetData(execution_context, output_chunk, sink,
                                      source_input);
      if (res == SourceResultType::FINISHED) {
        D_ASSERT(output_chunk.size() == 0);
        break;
      } else if (res == SourceResultType::BLOCKED) {
        blocked = true;
        return TaskExecutionResult::TASK_BLOCKED;
      }

      for (idx_t group_idx = 0; group_idx < group_by_size; group_idx++) {
        auto& group = grouped_aggregate_data.groups[group_idx];
        auto& bound_ref_expr = downCast<BoundReferenceExpression>(*group);
        group_chunk.data[bound_ref_expr.Index()].Reference(
          output_chunk.data[group_idx]);
      }

      for (const auto payload_index : payload_indexes) {
        for (idx_t child_idx = 0; child_idx < child_count; child_idx++) {
          aggregate_input_chunk.data[payload_index + child_idx].Reference(
            output_chunk.data[group_by_size + child_idx]);
        }
      }
      aggregate_input_chunk.SetChildCardinality(output_chunk.size());

      // Sink it into the main ht
      grouping_data.Visit([&](const auto& table) {
        table.Sink(execution_context, group_chunk, sink_input,
                   aggregate_input_chunk, aggregate_indexes);
      });
    }
    blocked = false;
  }
  grouping_data.Visit([&](const auto& table) {
    table.Combine(execution_context, global_sink_state, *local_sink_state);
  });
  return TaskExecutionResult::TASK_FINISHED;
}

SinkFinalizeType PhysicalHashAggregate::FinalizeDistinct(
  Pipeline& pipeline, Event& event, ClientContext& context,
  GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(gstate_p);
  D_ASSERT(distinct_collection_info);

  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping = groupings[i];
    auto& distinct_data = *grouping.distinct_data;
    auto& distinct_state = *gstate.grouping_states[i].distinct_state;

    for (idx_t table_idx = 0; table_idx < distinct_data.radix_tables.size();
         table_idx++) {
      if (!distinct_data.radix_tables[table_idx]) {
        continue;
      }
      auto& radix_table = distinct_data.radix_tables[table_idx];
      auto& radix_state = *distinct_state.radix_states[table_idx];
      radix_table->Finalize(context, radix_state);
    }
  }
  auto new_event = std::make_shared<HashAggregateDistinctFinalizeEvent>(
    context, pipeline, *this, gstate);
  event.InsertEvent(std::move(new_event));
  return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalHashAggregate::FinalizeInternal(
  Pipeline& pipeline, Event& event, ClientContext& context,
  GlobalSinkState& gstate_p, bool check_distinct) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(gstate_p);

  if (check_distinct && distinct_collection_info) {
    // There are distinct aggregates
    // If these are partitioned those need to be combined first
    // Then we Finalize again, skipping this step
    return FinalizeDistinct(pipeline, event, context, gstate_p);
  }

  for (idx_t i = 0; i < groupings.size(); i++) {
    auto& grouping = groupings[i];
    auto& grouping_gstate = gstate.grouping_states[i];
    grouping.Visit([&](const auto& table) {
      table.Finalize(context, *grouping_gstate.table_state);
    });
  }
  return SinkFinalizeType::READY;
}

class SearchWinnersTask final : public ExecutorTask {
 public:
  SearchWinnersTask(Pipeline& pipeline, std::shared_ptr<Event> event_p,
                    irs::GroupCounts& counts)
    : ExecutorTask(pipeline.executor, std::move(event_p)), counts(counts) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) final {
    counts.Search();
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const final { return "SearchWinnersTask"; }

 private:
  irs::GroupCounts& counts;
};

class SearchWinnersEvent final : public BasePipelineEvent {
 public:
  SearchWinnersEvent(Pipeline& pipeline_p, irs::GroupCounts& counts)
    : BasePipelineEvent(pipeline_p), counts(counts) {}

  void Schedule() final {
    std::vector<std::shared_ptr<Task>> tasks;
    tasks.reserve(counts.Threads());
    for (idx_t i = 0; i < counts.Threads(); i++) {
      tasks.push_back(std::make_shared<SearchWinnersTask>(
        *pipeline, shared_from_this(), counts));
    }
    SetTasks(std::move(tasks));
  }

 private:
  irs::GroupCounts& counts;
};

static void ReadAgain(Pipeline& pipeline, Event& after) {
  pipeline.ClearSource();
  auto read = std::make_shared<PipelineEvent>(pipeline.shared_from_this());
  after.InsertEvent(read);
  read->InsertEvent(
    std::make_shared<PipelineFinishEvent>(pipeline.shared_from_this()));
}

static bool ReadsAgain(Pipeline& pipeline, Event& event, ClientContext& context,
                       const PhysicalHashAggregate& op,
                       HashAggregateGlobalSinkState& gstate) {
  using Read = HashAggregateGlobalSinkState::Read;
  const auto threads = TaskScheduler::QueryThreads(context);
  switch (gstate.read) {
    case Read::TRIAL: {
      auto& scan = *op.counted_scan;
      scan.is_counted = gstate.has_many_groups;
      if (!scan.is_counted) {
        return false;
      }
      gstate.ResetForThreads(context, threads);
      scan.counts = std::make_unique<irs::GroupCounts>(
        context, scan.keys,
        op.grouped_aggregate_data.group_limit.limit.GetIndex(), scan.windows,
        threads);
      gstate.read = Read::COUNTS;
      ReadAgain(pipeline, event);
      return true;
    }
    case Read::COUNTS: {
      SDB_PARK_ONCE_ON_FAILURE("pause_between_group_reads");
      const auto search = std::make_shared<SearchWinnersEvent>(
        pipeline, *op.counted_scan->counts);
      event.InsertEvent(search);
      gstate.read = Read::WINNERS;
      ReadAgain(pipeline, *search);
      return true;
    }
    case Read::WINNERS: {
      const auto is_proven = op.counted_scan->counts->IsProven();
      op.counted_scan->counts.reset();
      if (is_proven) {
        return false;
      }
      gstate.ResetForThreads(context, threads);
      gstate.read = Read::EVERYTHING;
      ReadAgain(pipeline, event);
      return true;
    }
    case Read::EVERYTHING:
      return false;
  }
}

SinkFinalizeType PhysicalHashAggregate::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  if (ReadsAgain(pipeline, event, context, *this,
                 downCast<HashAggregateGlobalSinkState>(input.global_state))) {
    return SinkFinalizeType::READY;
  }
  return FinalizeInternal(pipeline, event, context, input.global_state, true);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class HashAggregateGlobalSourceState : public GlobalSourceState {
 public:
  HashAggregateGlobalSourceState(ClientContext& context,
                                 const PhysicalHashAggregate& op)
    : op(op) {
    for (auto& grouping : op.groupings) {
      radix_states.push_back(grouping.Visit([&](const auto& table) {
        return table.GetGlobalSourceState(context);
      }));
    }
    ResetState(context);
  }

  const PhysicalHashAggregate& op;
  std::atomic<idx_t> state_index;
  std::atomic<idx_t> reading_threads;

  std::vector<std::unique_ptr<GlobalSourceState>> radix_states;

 private:
  void ResetState(ClientContext& context) {
    state_index = 0;
    reading_threads = 0;
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      op.groupings[grouping_idx].Visit([&](const auto& table) {
        table.ResetGlobalSourceState(context, *radix_states[grouping_idx]);
      });
    }
    GlobalSourceState::Reset(context);
  }

 public:
  idx_t MaxThreads() override {
    // If there are no tables, we only need one thread.
    if (op.groupings.empty()) {
      return 1;
    }

    auto& ht_state = downCast<HashAggregateGlobalSinkState>(*op.sink_state);
    idx_t threads = 0;
    for (size_t sidx = 0; sidx < op.groupings.size(); ++sidx) {
      auto& grouping = op.groupings[sidx];
      auto& grouping_gstate = ht_state.grouping_states[sidx];
      threads += grouping.Visit([&](const auto& table) {
        return table.MaxThreads(*grouping_gstate.table_state);
      });
    }
    return std::max<idx_t>(1, threads);
  }

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override { ResetState(context); }
};

std::unique_ptr<GlobalSourceState> PhysicalHashAggregate::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<HashAggregateGlobalSourceState>(context, *this);
}

class HashAggregateLocalSourceState : public LocalSourceState {
 public:
  explicit HashAggregateLocalSourceState(ExecutionContext& context,
                                         const PhysicalHashAggregate& op,
                                         GlobalSourceState& gstate)
    : op(op) {
    for (auto& grouping : op.groupings) {
      radix_states.push_back(grouping.Visit(
        [&](const auto& table) { return table.GetLocalSourceState(context); }));
    }
    ResetState();
  }

  const PhysicalHashAggregate& op;
  optional_idx radix_idx;
  bool is_reading;
  std::vector<std::unique_ptr<LocalSourceState>> radix_states;

 private:
  void ResetState() {
    radix_idx.SetInvalid();
    is_reading = false;
  }

 public:
  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSourceState& gstate) override {
    ResetState();
    for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size();
         grouping_idx++) {
      op.groupings[grouping_idx].Visit([&](const auto& table) {
        table.ResetLocalSourceState(context, *radix_states[grouping_idx]);
      });
    }
  }
};

std::unique_ptr<LocalSourceState> PhysicalHashAggregate::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<HashAggregateLocalSourceState>(context, *this,
                                                         gstate);
}

SourceResultType PhysicalHashAggregate::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& sink_gstate = downCast<HashAggregateGlobalSinkState>(*sink_state);
  auto& gstate = downCast<HashAggregateGlobalSourceState>(input.global_state);
  auto& lstate = downCast<HashAggregateLocalSourceState>(input.local_state);
  if (!std::exchange(lstate.is_reading, true)) {
    gstate.reading_threads.fetch_add(1);
  }
  if (gstate.enough_rows.load()) {
    return SourceResultType::FINISHED;
  }
  while (true) {
    if (!lstate.radix_idx.IsValid()) {
      lstate.radix_idx = gstate.state_index.load();
    }
    const auto radix_idx = lstate.radix_idx.GetIndex();
    if (radix_idx >= groupings.size()) {
      break;
    }

    auto& grouping = groupings[radix_idx];
    auto& grouping_gstate = sink_gstate.grouping_states[radix_idx];

    OperatorSourceInput source_input{*gstate.radix_states[radix_idx],
                                     *lstate.radix_states[radix_idx],
                                     input.interrupt_state};
    const auto res = grouping.Visit([&](const auto& table) {
      return table.GetData(context, chunk, *grouping_gstate.table_state,
                           source_input);
    });
    if (res == SourceResultType::BLOCKED) {
      return res;
    }
    if (chunk.size() != 0) {
      return SourceResultType::HAVE_MORE_OUTPUT;
    }

    // move to the next table
    absl::MutexLock guard(gstate.lock);
    lstate.radix_idx = lstate.radix_idx.GetIndex() + 1;
    if (lstate.radix_idx.GetIndex() > gstate.state_index) {
      // we have not yet worked on the table
      // move the global index forwards
      gstate.state_index = lstate.radix_idx.GetIndex();
    }
    lstate.radix_idx = gstate.state_index.load();
  }

  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

void PhysicalHashAggregate::LocalSourceFinished(
  ExecutionContext&, GlobalSourceState& gstate_p,
  LocalSourceState& lstate_p) const {
  auto& gstate = downCast<HashAggregateGlobalSourceState>(gstate_p);
  auto& lstate = downCast<HashAggregateLocalSourceState>(lstate_p);
  if (!std::exchange(lstate.is_reading, false)) {
    return;
  }
  const auto is_done =
    gstate.enough_rows.load() || gstate.state_index.load() >= groupings.size();
  if (gstate.reading_threads.fetch_sub(1) != 1 || !is_done) {
    return;
  }
  auto& sink = downCast<HashAggregateGlobalSinkState>(*sink_state);
  for (idx_t i = 0; i < groupings.size(); ++i) {
    if (const auto table =
          std::get_if<GroupTopNTable>(&groupings[i].table_data)) {
      table->Release(*sink.grouping_states[i].table_state);
    }
  }
}

ProgressData PhysicalHashAggregate::GetProgress(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& sink_gstate = downCast<HashAggregateGlobalSinkState>(*sink_state);
  auto& gstate = downCast<HashAggregateGlobalSourceState>(gstate_p);
  ProgressData progress;
  for (idx_t radix_idx = 0; radix_idx < groupings.size(); radix_idx++) {
    progress.Add(groupings[radix_idx].Visit([&](const auto& table) {
      return table.GetProgress(
        context, *sink_gstate.grouping_states[radix_idx].table_state,
        *gstate.radix_states[radix_idx]);
    }));
  }
  return progress;
}

InsertionOrderPreservingMap<std::string> PhysicalHashAggregate::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  auto& groups = grouped_aggregate_data.groups;
  auto& aggregates = grouped_aggregate_data.aggregates;
  result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
  result["Aggregates"] =
    absl::StrJoin(aggregates, "\n", AggregateNameFormatter());
  for (auto& grouping : groupings) {
    grouping.Visit([&](const auto& table) { table.AddParams(result); });
  }
  if (counted_scan) {
    result["Counts First"] = counted_scan->is_counted ? "true" : "false";
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
