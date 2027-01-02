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

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/aggregate/group_top_n_table.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/top_groups.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/scalar/compressed_materialization/utils.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

PhysicalHashAggregate::PhysicalHashAggregate(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> expressions,
  std::vector<std::unique_ptr<Expression>> groups_p,
  idx_t estimated_cardinality, TupleDataValidityType group_validity,
  GroupLimit group_limit)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::HASH_GROUP_BY,
                     std::move(types), estimated_cardinality),
    grouped_aggregate_data(std::move(groups_p), std::move(expressions),
                           std::move(group_limit)),
    table(std::in_place_type<RadixPartitionedHashTable>, grouped_aggregate_data,
          group_validity) {
  const auto& aggregates = grouped_aggregate_data.aggregates;
  SDB_ASSERT(!grouped_aggregate_data.groups.empty());
  SDB_ASSERT(absl::c_none_of(
    aggregates, [](const std::unique_ptr<Expression>& aggregate) {
      return downCast<BoundAggregateExpression>(*aggregate).IsDistinct();
    }));
  payload_columns = AggregateObject::BindPayload(aggregates);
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
class HashAggregateGlobalSinkState : public GlobalSinkState {
 public:
  HashAggregateGlobalSinkState(const PhysicalHashAggregate& op,
                               ClientContext& context)
    : op(op), table_state(op.Visit([&](const auto& table) {
        return table.GetGlobalSinkState(
          context, {.rows = op.InputCardinality(),
                    .knows_rows = !op.children.empty() &&
                                  KnowsRows(context, op.children[0])});
      })) {
    if (op.top_groups) {
      op.top_groups->Start();
    }
  }
  ~HashAggregateGlobalSinkState() override {
    if (op.top_groups) {
      op.top_groups->Stop();
    }
  }

  const PhysicalHashAggregate& op;
  const std::unique_ptr<GlobalSinkState> table_state;

  bool SupportsReuse() const override { return true; }

  void Reset(ClientContext& context) override {
    ResetForThreads(context, TaskScheduler::QueryThreads(context));
  }

  void ResetForThreads(ClientContext& context, idx_t thread_count) override {
    op.Visit([&](const auto& table) {
      table.ResetGlobalSinkState(context, *table_state, thread_count);
    });
    GlobalSinkState::Reset(context);
  }

  void AdjustRescheduledWorkers(ClientContext& context,
                                idx_t scheduled_workers) override {
    op.Visit([&](const auto& table) {
      table.AdjustScheduledWorkers(context, *table_state, scheduled_workers);
    });
  }
};

class HashAggregateLocalSinkState : public LocalSinkState {
 public:
  HashAggregateLocalSinkState(const PhysicalHashAggregate& op,
                              ExecutionContext& context)
    : op(op), table_state(op.Visit([&](const auto& table) {
        return table.GetLocalSinkState(context);
      })) {
    auto& payload_types = op.grouped_aggregate_data.payload_types;
    if (!payload_types.empty()) {
      aggregate_input_chunk.InitializeEmpty(payload_types);
    }
  }

  const PhysicalHashAggregate& op;
  DataChunk aggregate_input_chunk;
  const std::unique_ptr<LocalSinkState> table_state;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSinkState& gstate_p) override {
    auto& gstate = downCast<HashAggregateGlobalSinkState>(gstate_p);
    // Sink repopulates every aggregate-input column by reference before use, so
    // we just clear it here. Use Reset() rather than SetChildCardinality(0):
    // the chunk may still hold non-flat (e.g. dictionary) references from a
    // previous iteration that SetChildCardinality cannot resize.
    aggregate_input_chunk.Reset();
    op.Visit([&](const auto& table) {
      table.ResetLocalSinkState(context, *gstate.table_state, *table_state);
    });
  }
};

bool PhysicalHashAggregate::TryFuseTopN(ClientContext& context, idx_t offset) {
  auto& data = grouped_aggregate_data;
  D_ASSERT(data.group_limit.limit.GetIndex() != 0);
  if (!GroupTopNTable::Fits(context, data, Table().GetLayout())) {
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
  const auto group_validity = Table().group_validity;
  const auto is_sorted = GroupTopNTable::Sorts(context, data, group_limit);
  table.emplace<GroupTopNTable>(data, group_validity, std::move(group_limit),
                                is_sorted, is_sorted ? offset : 0);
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
  if (!GroupedAggregateData::CanLimitGroups(data.groups, data.aggregates) ||
      aggregate.ReturnsTopGroups()) {
    return nullptr;
  }
  return &aggregate;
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

SinkResultType PhysicalHashAggregate::Sink(ExecutionContext& context,
                                           DataChunk& chunk,
                                           OperatorSinkInput& input) const {
  auto& local_state = downCast<HashAggregateLocalSinkState>(input.local_state);
  auto& global_state =
    downCast<HashAggregateGlobalSinkState>(input.global_state);

  DataChunk& aggregate_input_chunk = local_state.aggregate_input_chunk;
  aggregate_input_chunk.ReferenceColumns(chunk, payload_columns);
  aggregate_input_chunk.SetChildCardinality(chunk.size());
  aggregate_input_chunk.Verify();

  InterruptState interrupt_state;
  OperatorSinkInput sink_input{*global_state.table_state,
                               *local_state.table_state, interrupt_state};
  return Visit([&](const auto& table) {
    return table.Sink(context, chunk, sink_input, aggregate_input_chunk);
  });
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalHashAggregate::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(input.global_state);
  auto& lstate = downCast<HashAggregateLocalSinkState>(input.local_state);
  if (top_groups && !top_groups->KeepsGroups()) {
    return SinkCombineResultType::FINISHED;
  }
  if (top_groups && top_groups->ReadsWinners()) {
    top_groups->Counts()->AddGroups(
      std::get<RadixPartitionedHashTable>(table).CountGroups(
        context.client, *lstate.table_state));
  }

  Visit([&](const auto& table) {
    table.Combine(context, *gstate.table_state, *lstate.table_state);
  });
  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalHashAggregate::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<HashAggregateGlobalSinkState>(input.global_state);
  if (top_groups && top_groups->StartNextRead(
                      pipeline, event, context, [&](const idx_t threads) {
                        gstate.ResetForThreads(context, threads);
                      })) {
    return SinkFinalizeType::READY;
  }
  Visit(
    [&](const auto& table) { table.Finalize(context, *gstate.table_state); });
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class HashAggregateGlobalSourceState : public GlobalSourceState {
 public:
  HashAggregateGlobalSourceState(ClientContext& context,
                                 const PhysicalHashAggregate& op)
    : op(op), table_state(op.Visit([&](const auto& table) {
        return table.GetGlobalSourceState(context);
      })) {
    ResetState(context);
  }

  const PhysicalHashAggregate& op;
  const std::unique_ptr<GlobalSourceState> table_state;
  std::atomic<idx_t> reading_threads;
  std::atomic<bool> is_done;

 private:
  void ResetState(ClientContext& context) {
    reading_threads = 0;
    is_done = false;
    op.Visit([&](const auto& table) {
      table.ResetGlobalSourceState(context, *table_state);
    });
    GlobalSourceState::Reset(context);
  }

 public:
  idx_t MaxThreads() override {
    const auto& sink = downCast<HashAggregateGlobalSinkState>(*op.sink_state);
    return std::max<idx_t>(1, op.Visit([&](const auto& table) {
      return table.MaxThreads(*sink.table_state);
    }));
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
  HashAggregateLocalSourceState(ExecutionContext& context,
                                const PhysicalHashAggregate& op)
    : op(op), table_state(op.Visit([&](const auto& table) {
        return table.GetLocalSourceState(context);
      })) {}

  const PhysicalHashAggregate& op;
  const std::unique_ptr<LocalSourceState> table_state;
  bool is_reading = false;

  bool SupportsReuse() const override { return true; }

  void Reset(ExecutionContext& context, GlobalSourceState&) override {
    is_reading = false;
    op.Visit([&](const auto& table) {
      table.ResetLocalSourceState(context, *table_state);
    });
  }
};

std::unique_ptr<LocalSourceState> PhysicalHashAggregate::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState&) const {
  return std::make_unique<HashAggregateLocalSourceState>(context, *this);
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
  OperatorSourceInput source_input{*gstate.table_state, *lstate.table_state,
                                   input.interrupt_state};
  const auto result = Visit([&](const auto& table) {
    return table.GetData(context, chunk, *sink_gstate.table_state,
                         source_input);
  });
  if (result == SourceResultType::BLOCKED) {
    return result;
  }
  if (chunk.size() != 0) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  gstate.is_done = true;
  return SourceResultType::FINISHED;
}

void PhysicalHashAggregate::LocalSourceFinished(
  ExecutionContext&, GlobalSourceState& gstate_p,
  LocalSourceState& lstate_p) const {
  auto& gstate = downCast<HashAggregateGlobalSourceState>(gstate_p);
  auto& lstate = downCast<HashAggregateLocalSourceState>(lstate_p);
  if (!std::exchange(lstate.is_reading, false)) {
    return;
  }
  const auto is_done = gstate.enough_rows.load() || gstate.is_done.load();
  if (gstate.reading_threads.fetch_sub(1) != 1 || !is_done) {
    return;
  }
  if (const auto top_n = std::get_if<GroupTopNTable>(&table)) {
    top_n->Release(
      *downCast<HashAggregateGlobalSinkState>(*sink_state).table_state);
  }
}

ProgressData PhysicalHashAggregate::GetProgress(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& sink_gstate = downCast<HashAggregateGlobalSinkState>(*sink_state);
  auto& gstate = downCast<HashAggregateGlobalSourceState>(gstate_p);
  return Visit([&](const auto& table) {
    return table.GetProgress(context, *sink_gstate.table_state,
                             *gstate.table_state);
  });
}

InsertionOrderPreservingMap<std::string> PhysicalHashAggregate::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  auto& groups = grouped_aggregate_data.groups;
  auto& aggregates = grouped_aggregate_data.aggregates;
  result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
  result["Aggregates"] =
    absl::StrJoin(aggregates, "\n", AggregateNameFormatter());
  const bool counted = Table().StoresHashOnly() && !Table().ReadsValues();
  std::vector<const Expression*> not_returned;
  for (idx_t i = 0; i < groups.size(); i++) {
    if (counted || !grouped_aggregate_data.ReadsGroup(i)) {
      not_returned.push_back(groups[i].get());
    }
  }
  if (!not_returned.empty()) {
    result[counted ? "Counted Groups" : "Unread Groups"] =
      absl::StrJoin(not_returned, "\n", ExpressionNameFormatter());
  }
  Visit([&](const auto& table) { table.AddParams(result); });
  if (top_groups) {
    result["Top Groups"] = top_groups->Way();
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
