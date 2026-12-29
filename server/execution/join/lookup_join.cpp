////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/execution/join/lookup_join.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_join.h>

#include <algorithm>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/executor_task.hpp"
#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/thread_context.hpp"
#include "server/session/profiler/profiling_node.hpp"

namespace duckdb {

PhysicalLookupJoin::PhysicalLookupJoin(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  PhysicalOperator& ids, PhysicalTableScan& source, TableFunction lookup_p,
  std::vector<idx_t> row_id_columns_p, std::vector<std::string> key_names_p,
  bool ordered_p, idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::LOOKUP_JOIN,
                     std::move(types), estimated_cardinality),
    lookup(std::move(lookup_p)),
    row_id_columns(std::move(row_id_columns_p)),
    key_names(std::move(key_names_p)),
    output_columns(this->types.size()),
    ordered(ordered_p) {
  absl::c_iota(output_columns, 0);
  children.push_back(ids);
  children.push_back(source);
}

const PhysicalTableScan& PhysicalLookupJoin::Source() const {
  return downCast<PhysicalTableScan>(children[1].get());
}

struct LookupJoinColumns {
  idx_t first = 0;
  std::vector<LogicalType> types;
  std::unique_ptr<TableFunctionInitInput> input;
  std::unique_ptr<GlobalTableFunctionState> lookup_state;
};

class LookupJoinGlobalSinkState : public GlobalSinkState {
 public:
  std::vector<std::unique_ptr<DataChunk>> input;
  idx_t count = 0;
  std::unique_ptr<GlobalTableFunctionState> lookup_state;
  DataChunk ids;
  std::vector<sel_t> order;
  idx_t batch_size = 0;
  idx_t batch_count = 0;
  std::vector<LookupJoinColumns> column_parts;
  std::atomic<idx_t> next_batch{0};
  absl::Mutex lock;
  DataChunk fetched;
  idx_t found = 0;
  std::vector<idx_t> fetched_row;
};

std::unique_ptr<GlobalSinkState> PhysicalLookupJoin::GetGlobalSinkState(
  ClientContext& context) const {
  auto result = std::make_unique<LookupJoinGlobalSinkState>();
  if (lookup.init_global) {
    auto& source = Source();
    TableFunctionInitInput input(source.bind_data.get(), source.column_ids,
                                 source.projection_ids, nullptr, nullptr, this);
    input.scope = source.scope.get();
    result->lookup_state = lookup.init_global(context, input);
  }
  return std::move(result);
}

class LookupJoinLocalSinkState : public LocalSinkState {
 public:
  std::vector<std::unique_ptr<DataChunk>> input;
  idx_t count = 0;
};

std::unique_ptr<LocalSinkState> PhysicalLookupJoin::GetLocalSinkState(
  ExecutionContext&) const {
  return std::make_unique<LookupJoinLocalSinkState>();
}

SinkResultType PhysicalLookupJoin::Sink(ExecutionContext& context,
                                        DataChunk& chunk,
                                        OperatorSinkInput& input) const {
  auto& local = downCast<LookupJoinLocalSinkState>(input.local_state);
  auto copy = std::make_unique<DataChunk>();
  copy->Initialize(context.client, children[0].get().GetTypes(), chunk.size());
  chunk.Copy(*copy);
  local.count += copy->size();
  local.input.push_back(std::move(copy));
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalLookupJoin::Combine(
  ExecutionContext&, OperatorSinkCombineInput& input) const {
  auto& sink = downCast<LookupJoinGlobalSinkState>(input.global_state);
  auto& local = downCast<LookupJoinLocalSinkState>(input.local_state);
  absl::MutexLock guard(sink.lock);
  sink.count += local.count;
  sink.input.insert(sink.input.end(),
                    std::make_move_iterator(local.input.begin()),
                    std::make_move_iterator(local.input.end()));
  return SinkCombineResultType::FINISHED;
}

class LookupJoinFetchTask : public ExecutorTask {
 public:
  LookupJoinFetchTask(std::shared_ptr<Event> event_p, ClientContext& context,
                      const PhysicalLookupJoin& op_p,
                      LookupJoinGlobalSinkState& sink_p, Pipeline& pipeline_p)
    : ExecutorTask(context, std::move(event_p), op_p),
      lookup_join(op_p),
      sink(sink_p),
      pipeline(pipeline_p) {}

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    ExecutionContext execution(pipeline.GetClientContext(), *thread_context,
                               &pipeline);
    if (sink.column_parts.empty()) {
      lookup_join.FetchBatches(execution, sink);
    } else {
      lookup_join.FetchColumns(execution, sink);
    }
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "LookupJoinFetchTask"; }

 private:
  const PhysicalLookupJoin& lookup_join;
  LookupJoinGlobalSinkState& sink;
  Pipeline& pipeline;
};

class LookupJoinFetchEvent : public BasePipelineEvent {
 public:
  LookupJoinFetchEvent(const PhysicalLookupJoin& op_p,
                       LookupJoinGlobalSinkState& sink_p, Pipeline& pipeline_p)
    : BasePipelineEvent(pipeline_p), lookup_join(op_p), sink(sink_p) {}

  void Schedule() override {
    auto& context = pipeline->GetClientContext();
    auto tasks = std::min<idx_t>(
      std::max<idx_t>(sink.batch_count, sink.column_parts.size()),
      TaskScheduler::QueryThreads(context));
    if (sink.lookup_state) {
      tasks = std::min<idx_t>(tasks, sink.lookup_state->MaxThreads());
    }
    std::vector<std::shared_ptr<Task>> fetch_tasks;
    for (idx_t t = 0; t < std::max<idx_t>(tasks, 1); t++) {
      fetch_tasks.push_back(std::make_unique<LookupJoinFetchTask>(
        shared_from_this(), context, lookup_join, sink, *pipeline));
    }
    SetTasks(std::move(fetch_tasks));
  }

  void FinishEvent() override { sink.fetched.SetCardinalityUnsafe(sink.found); }

 private:
  const PhysicalLookupJoin& lookup_join;
  LookupJoinGlobalSinkState& sink;
};

SinkFinalizeType PhysicalLookupJoin::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& sink = downCast<LookupJoinGlobalSinkState>(input.global_state);
  if (sink.count == 0) {
    return SinkFinalizeType::READY;
  }
  std::vector<LogicalType> id_types;
  std::vector<OrderModifiers> modifiers;
  for (auto column : row_id_columns) {
    id_types.push_back(children[0].get().GetTypes()[column]);
    modifiers.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST);
  }
  sink.ids.Initialize(context, id_types, sink.count);
  irs::KeyColumns sort(id_types, modifiers, sink.count,
                       irs::KeyColumns::TextOwner::Columns);
  DataChunk chunk_ids;
  chunk_ids.InitializeEmpty(id_types);
  idx_t offset = 0;
  for (auto& chunk : sink.input) {
    for (idx_t i = 0; i < row_id_columns.size(); i++) {
      auto& column = chunk->data[row_id_columns[i]];
      VectorOperations::Copy(column, sink.ids.data[i], chunk->size(), 0,
                             offset);
      chunk_ids.data[i].Reference(column);
    }
    chunk_ids.CheckCardinality(chunk->size());
    sort.Append(chunk_ids);
    offset += chunk->size();
  }
  sink.ids.SetCardinalityUnsafe(sink.count);
  sink.order.resize(sink.count);
  irs::KeyColumns::Sorter(sort).Sort(0, sink.count, sink.order.data());

  sink.batch_count =
    (sink.count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
  sink.batch_size = (sink.count + sink.batch_count - 1) / sink.batch_count;
  if (sink.batch_count == 1 && lookup.projection_pushdown) {
    SplitColumns(context, sink);
    sink.fetched.InitializeEmpty(Source().GetTypes());
    sink.found = sink.count;
  } else {
    sink.fetched.Initialize(context, Source().GetTypes(), sink.count);
  }
  sink.fetched_row.assign(sink.count, DConstants::INVALID_INDEX);
  event.InsertEvent(
    std::make_shared<LookupJoinFetchEvent>(*this, sink, pipeline));
  return SinkFinalizeType::READY;
}

void PhysicalLookupJoin::SplitColumns(ClientContext& context,
                                      GlobalSinkState& sink_p) const {
  static constexpr idx_t kColumnsPerPart = 8;
  auto& sink = downCast<LookupJoinGlobalSinkState>(sink_p);
  const auto& source = Source();
  const auto& types = source.GetTypes();
  const auto parts = std::clamp<idx_t>(types.size() / kColumnsPerPart, 1,
                                       TaskScheduler::QueryThreads(context));
  sink.column_parts.resize(parts);
  for (idx_t p = 0; p < parts; p++) {
    auto& part = sink.column_parts[p];
    part.first = types.size() * p / parts;
    const auto end = types.size() * (p + 1) / parts;
    std::vector<ColumnIndex> column_ids;
    for (auto c = part.first; c < end; c++) {
      column_ids.push_back(source.column_ids[source.projection_ids.empty()
                                               ? c
                                               : source.projection_ids[c]]);
      part.types.push_back(types[c]);
    }
    part.input = std::make_unique<TableFunctionInitInput>(
      source.bind_data.get(), std::move(column_ids), std::vector<idx_t>{},
      nullptr, nullptr, this);
    part.input->scope = source.scope.get();
    part.lookup_state = lookup.init_global(context, *part.input);
  }
}

void PhysicalLookupJoin::FetchColumns(ExecutionContext& context,
                                      GlobalSinkState& sink_p) const {
  auto& sink = downCast<LookupJoinGlobalSinkState>(sink_p);
  const auto& source = Source();
  std::vector<idx_t> survivors(sink.count);
  DataChunk ids;
  ids.InitializeEmpty(sink.ids.GetTypes());
  ids.Slice(sink.ids, SelectionVector(sink.order.data(), sink.count),
            sink.count);
  for (auto p = sink.next_batch++; p < sink.column_parts.size();
       p = sink.next_batch++) {
    const auto& part = sink.column_parts[p];
    const auto local_state =
      lookup.init_local(context, *part.input, part.lookup_state.get());
    DataChunk fetched;
    fetched.InitializeEmpty(part.types);
    TableFunctionInput data(source.bind_data.get(), local_state.get(),
                            part.lookup_state.get());
    data.pk_survivors = survivors;
    lookup.in_out_function(context, data, ids, fetched);
    D_ASSERT(fetched.size() == sink.count);
    for (idx_t c = 0; c < fetched.ColumnCount(); c++) {
      sink.fetched.data[part.first + c].Reference(fetched.data[c]);
    }
    if (p != 0) {
      continue;
    }
    if (context.thread.profiler.IsEnabled()) {
      context.thread.profiler.GetOperatorMetrics(source).elements_returned +=
        sink.count;
    }
    for (idx_t r = 0; r < sink.count; r++) {
      sink.fetched_row[sink.order[survivors[r]]] = r;
    }
  }
}

void PhysicalLookupJoin::FetchBatches(ExecutionContext& context,
                                      GlobalSinkState& sink_p) const {
  auto& sink = downCast<LookupJoinGlobalSinkState>(sink_p);
  auto& source = Source();
  std::unique_ptr<LocalTableFunctionState> local_state;
  if (lookup.init_local) {
    TableFunctionInitInput input(source.bind_data.get(), source.column_ids,
                                 source.projection_ids, nullptr, nullptr, this);
    input.scope = source.scope.get();
    local_state = lookup.init_local(context, input, sink.lookup_state.get());
  }
  DataChunk ids;
  ids.InitializeEmpty(sink.ids.GetTypes());
  DataChunk fetched;
  fetched.Initialize(context.client, source.GetTypes());
  auto survivors =
    std::make_unique_for_overwrite<idx_t[]>(STANDARD_VECTOR_SIZE);
  for (auto batch = sink.next_batch++; batch < sink.batch_count;
       batch = sink.next_batch++) {
    const auto begin = batch * sink.batch_size;
    const auto count = std::min<idx_t>(sink.batch_size, sink.count - begin);
    ids.Slice(sink.ids, SelectionVector(sink.order.data() + begin, count),
              count);
    fetched.Reset();
    TableFunctionInput data(source.bind_data.get(), local_state.get(),
                            sink.lookup_state.get());
    data.pk_survivors = std::span<idx_t>(survivors.get(), count);
    lookup.in_out_function(context, data, ids, fetched);

    const auto found = fetched.size();
    if (context.thread.profiler.IsEnabled()) {
      context.thread.profiler.GetOperatorMetrics(source).elements_returned +=
        found;
    }
    absl::MutexLock guard(sink.lock);
    for (idx_t c = 0; c < fetched.ColumnCount(); c++) {
      VectorOperations::Copy(fetched.data[c], sink.fetched.data[c], found, 0,
                             sink.found);
    }
    for (idx_t r = 0; r < found; r++) {
      sink.fetched_row[sink.order[begin + survivors[r]]] = sink.found + r;
    }
    sink.found += found;
  }
}

class LookupJoinGlobalSourceState : public GlobalSourceState {
 public:
  idx_t chunk_index = 0;
  idx_t position = 0;
  SelectionVector input_sel{STANDARD_VECTOR_SIZE};
  SelectionVector fetched_sel{STANDARD_VECTOR_SIZE};
};

std::unique_ptr<GlobalSourceState> PhysicalLookupJoin::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<LookupJoinGlobalSourceState>();
}

SourceResultType PhysicalLookupJoin::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& sink = downCast<LookupJoinGlobalSinkState>(*sink_state);
  auto& state = downCast<LookupJoinGlobalSourceState>(input.global_state);
  while (state.chunk_index < sink.input.size()) {
    auto& ids = *sink.input[state.chunk_index++];
    idx_t found = 0;
    for (idx_t r = 0; r < ids.size(); r++) {
      const auto row = sink.fetched_row[state.position + r];
      if (row == DConstants::INVALID_INDEX) {
        continue;
      }
      state.input_sel.set_index(found, r);
      state.fetched_sel.set_index(found, row);
      found++;
    }
    state.position += ids.size();
    if (found == 0) {
      continue;
    }
    for (idx_t c = 0; c < output_columns.size(); c++) {
      const auto column = output_columns[c];
      if (column < ids.ColumnCount()) {
        chunk.data[c].Slice(ids.data[column], state.input_sel, found);
      } else {
        chunk.data[c].Slice(sink.fetched.data[column - ids.ColumnCount()],
                            state.fetched_sel, found);
      }
    }
    chunk.SetCardinalityUnsafe(found);
    return state.chunk_index < sink.input.size()
             ? SourceResultType::HAVE_MORE_OUTPUT
             : SourceResultType::FINISHED;
  }
  return SourceResultType::FINISHED;
}

InsertionOrderPreservingMap<std::string> PhysicalLookupJoin::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["Key"] = absl::StrJoin(key_names, ", ");
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

void PhysicalLookupJoin::BuildPipelines(Pipeline& current,
                                        MetaPipeline& meta_pipeline) {
  op_state.reset();
  sink_state.reset();
  meta_pipeline.GetState().SetPipelineSource(current, *this);
  auto& child_meta_pipeline =
    meta_pipeline.CreateChildMetaPipeline(current, *this);
  child_meta_pipeline.Build(children[0].get());
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalLookupJoin::GetSources() const {
  return {*this};
}

}  // namespace duckdb
