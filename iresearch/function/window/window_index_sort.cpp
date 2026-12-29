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

#include "iresearch/function/window/window_index_sort.hpp"

#include <limits>
#include <numeric>
#include <utility>

#include "iresearch/common/fault_points.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

WindowIndexSort::Local::Local(ExecutionContext& context,
                              WindowIndexSort& index_sort)
  : index_sort(index_sort), sink(index_sort.AddSink(context)) {
  sort_chunk.Initialize(context.client, index_sort.types);
}

void WindowIndexSort::Local::Sink(ExecutionContext& context, DataChunk& chunk,
                                  const idx_t row_idx,
                                  optional_ptr<SelectionVector> filter_sel,
                                  const idx_t filtered,
                                  InterruptState& interrupt) {
  sort_chunk.Reset();
  const auto& order_idx = index_sort.order_idx;
  for (idx_t c = 0; c < order_idx.size(); ++c) {
    sort_chunk.data[c].Reference(chunk.data[order_idx[c]]);
  }
  sort_chunk.data.back().Sequence(static_cast<int64_t>(row_idx), 1,
                                  chunk.size());
  if (filter_sel) {
    sort_chunk.Slice(*filter_sel, filtered);
  }
  OperatorSinkInput input{*index_sort.global_sink, sink, interrupt};
  index_sort.sort->Sink(context, sort_chunk, input);
}

WindowIndexSort::WindowIndexSort(ClientContext& client,
                                 std::span<const BoundOrderByNode> orders,
                                 std::vector<column_t> order_idx_p,
                                 const idx_t count, const bool unique)
  : allocator(Allocator::Get(client)),
    threads(TaskScheduler::QueryThreads(client)),
    columns(orders.size() + 1),
    key_columns(orders.size() + unique),
    order_idx(std::move(order_idx_p)),
    narrow(count < std::numeric_limits<uint32_t>::max() &&
           !SDB_FAILURE_ARMED("force_external")) {
  std::iota(columns.begin(), columns.end(), 0);
  std::iota(key_columns.begin(), key_columns.end(), 0);

  types.reserve(columns.size());
  std::vector<BoundOrderByNode> keys;
  keys.reserve(key_columns.size());
  for (const auto& order : orders) {
    const auto& type = types.emplace_back(order.expression->GetReturnType());
    keys.emplace_back(
      order.type, order.null_order,
      std::make_unique<BoundReferenceExpression>(type, keys.size()));
  }
  const auto& index_type =
    types.emplace_back(narrow ? LogicalType::UINTEGER : LogicalType::UBIGINT);
  if (unique) {
    keys.emplace_back(
      OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
      std::make_unique<BoundReferenceExpression>(index_type, IndexColumn()));
  }

  sort = std::make_unique<Sort>(client, keys, types, columns);
  global_sink = sort->GetGlobalSinkState(client, count);
}

LocalSinkState& WindowIndexSort::AddSink(ExecutionContext& context) {
  auto sink = sort->GetLocalSinkState(context);
  absl::MutexLock guard(lock);
  return *sinks.emplace_back(std::move(sink));
}

template<typename F>
void WindowIndexSort::VisitBlocks(ClientContext& client, const Step step,
                                  F&& visit) {
  const auto tasks = Tasks();
  steps.Run(step, tasks, [&](const idx_t task) {
    client.InterruptCheck();
    const auto count = sorted->ChunkCount();
    const Blocks blocks{task, task * count / tasks, (task + 1) * count / tasks};
    if (blocks.begin < blocks.end) {
      visit(blocks);
    }
  });
}

void WindowIndexSort::Finalize(ExecutionContext& context,
                               InterruptState& interrupt) {
  const auto tasks = Tasks();
  steps.Run(COMBINE, tasks, [&](const idx_t task) {
    OperatorSinkCombineInput combine{*global_sink, *sinks[task], interrupt};
    sort->Combine(context, combine);
  });
  steps.Run(SORT, 1, [&](idx_t) {
    OperatorSinkFinalizeInput finalize{*global_sink, interrupt};
    sort->Finalize(context.client, finalize);
    source = sort->GetGlobalSourceState(context.client, *global_sink);
  });
  steps.Run(MATERIALIZE, tasks, [&](idx_t) {
    const auto local = sort->GetLocalSourceState(context, *source);
    OperatorSourceInput input{*source, *local, interrupt};
    sort->MaterializeColumnData(context, input);
  });
  steps.Run(COLLECT, 1, [&](idx_t) {
    const auto local = sort->GetLocalSourceState(context, *source);
    OperatorSourceInput input{*source, *local, interrupt};
    sorted = sort->GetColumnData(input);
    source.reset();
    Allocate(sorted->Count());
  });
  VisitBlocks(context.client, BUILD_BLOCKS,
              [&](const Blocks& blocks) { BuildBlocks(blocks); });
  VisitBlocks(context.client, FINISH_BLOCKS,
              [&](const Blocks& blocks) { FinishBlocks(blocks); });
  steps.Run(FINISH, 1, [&](idx_t) {
    Finish();
    for (auto& sink : sinks) {
      sink.reset();
    }
    global_sink.reset();
    sorted.reset();
  });
}

}  // namespace duckdb
