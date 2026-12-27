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

#include "iresearch/common/sorting/sort.hpp"

#include <limits>
#include <utility>

#include "iresearch/common/sorting/known_rows.hpp"
#include "iresearch/common/sorting/parts_ahead.hpp"
#include "iresearch/common/sorting/row_merge.hpp"
#include "iresearch/common/sorting/row_sorter.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/batched_data_collection.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

Sort::Sort(ClientContext& context, const std::vector<BoundOrderByNode>& orders,
           const std::vector<LogicalType>& input_types,
           const std::vector<idx_t>& projection_map)
  : Sort(context, orders, input_types, projection_map, std::nullopt) {}

Sort::Sort(ClientContext& context, const std::vector<BoundOrderByNode>& orders,
           const std::vector<LogicalType>& input_types,
           const std::vector<idx_t>& projection_map,
           std::optional<SortTop> top_p)
  : rows(orders, input_types, projection_map, irs::KeyedRows::Texts::Packed),
    format(context, rows),
    top(std::move(top_p)) {
  order_expressions.reserve(orders.size());
  for (auto& order : orders) {
    order_expressions.push_back(order.expression->Copy());
  }
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class SortGlobalSinkState : public GlobalSinkState {
 public:
  struct Bound {
    Bound(const irs::KeyedRows& rows, const SortTop& top)
      : boundary(rows.OrderTypes()[0], rows.OrderModifiers()[0], top.filter),
        known(top.offset + top.limit, boundary) {}

    SortKeyBoundary boundary;
    irs::KnownRows known;
  };

  SortGlobalSinkState(ClientContext& context, const irs::RowFormat& format,
                      std::unique_ptr<Bound> bound_p, const idx_t expected_rows)
    : bound(std::move(bound_p)),
      sorter(context, format, bound ? &bound->known : nullptr, expected_rows,
             irs::RowSorter::Reader::PassesRowsOn) {}

  const std::unique_ptr<Bound> bound;
  irs::RowSorter sorter;
  MonotonicProgress progress;
};

struct SortAppender {
  SortAppender(
    ClientContext& context,
    const std::vector<std::unique_ptr<Expression>>& order_expressions,
    const irs::KeyedRows& columns, SortGlobalSinkState& gstate)
    : executor(context, order_expressions), sorted(gstate.sorter) {
    order_values.Initialize(context, columns.OrderTypes());
    columns.Initialize(BufferAllocator::Get(context), rows);
    if (gstate.bound) {
      bounded.emplace(context, columns);
    }
  }

  struct Bounded {
    Bounded(ClientContext& context, const irs::KeyedRows& columns)
      : filter(BufferAllocator::Get(context), columns.OrderTypes(),
               columns.OrderModifiers()) {}

    SortKeyBoundaryFilter filter;
    SelectionVector sel{STANDARD_VECTOR_SIZE};
  };

  ExpressionExecutor executor;
  DataChunk order_values;
  DataChunk rows;
  std::optional<Bounded> bounded;
  irs::RowSorter::Local sorted;
};

class SortLocalSinkState : public LocalSinkState {
 public:
  std::optional<SortAppender> appender;
};

std::unique_ptr<GlobalSinkState> Sort::GetGlobalSinkState(
  ClientContext& context, const idx_t expected_rows) const {
  std::unique_ptr<SortGlobalSinkState::Bound> bound;
  if (top) {
    bound = std::make_unique<SortGlobalSinkState::Bound>(rows, *top);
  }
  return std::make_unique<SortGlobalSinkState>(context, format,
                                               std::move(bound), expected_rows);
}

std::unique_ptr<LocalSinkState> Sort::GetLocalSinkState(
  ExecutionContext&) const {
  return std::make_unique<SortLocalSinkState>();
}

SinkResultType Sort::Sink(ExecutionContext& context, DataChunk& chunk,
                          OperatorSinkInput& input) const {
  auto& gstate = downCast<SortGlobalSinkState>(input.global_state);
  auto& lstate = downCast<SortLocalSinkState>(input.local_state);
  if (chunk.size() == 0) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  if (!lstate.appender) {
    lstate.appender.emplace(context.client, order_expressions, rows, gstate);
  }
  auto& appender = *lstate.appender;
  appender.order_values.Reset();
  appender.executor.Execute(chunk, appender.order_values);
  if (auto& bounded = appender.bounded;
      bounded &&
      !bounded->filter.Slice(gstate.bound->boundary, appender.order_values,
                             chunk, bounded->sel)) {
    return SinkResultType::NEED_MORE_INPUT;
  }
  rows.Fill(chunk, appender.order_values, appender.rows);
  gstate.sorter.Append(appender.sorted, appender.rows);
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType Sort::Combine(ExecutionContext&,
                                    OperatorSinkCombineInput& input) const {
  auto& lstate = downCast<SortLocalSinkState>(input.local_state);
  if (lstate.appender) {
    downCast<SortGlobalSinkState>(input.global_state)
      .sorter.Finish(lstate.appender->sorted);
  }
  return SinkCombineResultType::FINISHED;
}

SinkFinalizeType Sort::Finalize(ClientContext& context,
                                OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<SortGlobalSinkState>(input.global_state);
  if (gstate.sorter.SortedRows() == 0) {
    return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class SortGlobalSourceState : public GlobalSourceState {
 public:
  SortGlobalSourceState(irs::RowSorter& sorter, idx_t batch_rows,
                        irs::RowRange range, idx_t most_in_order)
    : merging(range.begin >= std::min<idx_t>(range.end, sorter.SortedRows())
                ? irs::RowSorter::Merging{}
                : sorter.StartMerge(batch_rows, range)),
      parts(merging.merge ? merging.merge->Parts() : 0),
      rows(merging.merge ? merging.merge->Rows() : 0),
      most_in_order(most_in_order),
      unfinished_parts(parts) {}

  idx_t MaxThreads() override {
    return std::max<idx_t>(std::min<idx_t>(parts, merging.threads), 1);
  }
  idx_t MaxThreadsInOrder() override {
    return rows <= most_in_order ? 1 : MaxThreads();
  }

  void FinishPart() {
    if (unfinished_parts.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      FreeRows();
    }
  }

  void FreeRows() {
    merging.merge.reset();
    merging.memory.reset();
  }

  irs::RowSorter::Merging merging;
  const idx_t parts;
  const idx_t rows;
  const idx_t most_in_order;
  std::atomic<idx_t> next_part{0};
  std::atomic<idx_t> unfinished_parts;
  std::atomic<idx_t> given_rows{0};
  std::atomic<idx_t> materializing{0};

  //! Materialized column data (optional)
  std::unique_ptr<BatchedDataCollection> column_data;
};

class SortLocalSourceState : public LocalSourceState {
 public:
  explicit SortLocalSourceState(const irs::RowFormat& format)
    : gatherer(format) {}

  irs::RowGatherer gatherer;
  irs::RowMerge::Scan::Buffers buffers;
  idx_t part = 0;
  idx_t rows_of_part = 0;
  idx_t batch = 0;
  idx_t unreported_rows = 0;
  std::optional<irs::RowMerge::Scan> scan;
  std::unique_ptr<irs::PartsAhead> ahead;
};

idx_t Sort::MostRowsInOrder() const {
  if (!top) {
    return DEFAULT_ROW_GROUP_SIZE;
  }
  return top->keeps_few_rows ? 2 * DEFAULT_ROW_GROUP_SIZE
                             : std::numeric_limits<idx_t>::max();
}

std::unique_ptr<GlobalSourceState> Sort::GetGlobalSourceState(
  ClientContext&, GlobalSinkState& sink) const {
  return GetBatchedSourceState(sink, optional_idx());
}

std::unique_ptr<GlobalSourceState> Sort::GetBatchedSourceState(
  GlobalSinkState& sink, optional_idx batch_size) const {
  const bool makes_batches =
    batch_size.IsValid() && batch_size.GetIndex() <= DEFAULT_ROW_GROUP_SIZE;
  const auto batch_rows = makes_batches ? batch_size.GetIndex() : 0;
  const auto range = top ? irs::RowRange{top->offset, top->offset + top->limit}
                         : irs::RowRange{};
  return std::make_unique<SortGlobalSourceState>(
    downCast<SortGlobalSinkState>(sink).sorter, batch_rows, range,
    MostRowsInOrder());
}

std::unique_ptr<LocalSourceState> Sort::GetLocalSourceState(
  ExecutionContext&, GlobalSourceState&) const {
  return std::make_unique<SortLocalSourceState>(format);
}

void Sort::ReadAhead(ClientContext& context, GlobalSourceState& gstate_p,
                     LocalSourceState& lstate) const {
  auto& gstate = downCast<SortGlobalSourceState>(gstate_p);
  auto& merging = gstate.merging;
  const auto held_parts =
    merging.merge ? merging.SplitForOneReader(context) : 0;
  if (held_parts < 2) {
    return;
  }
  downCast<SortLocalSourceState>(lstate).ahead =
    std::make_unique<irs::PartsAhead>(context, gstate, *merging.merge, format,
                                      held_parts);
}

static bool NextRows(SortGlobalSourceState& gstate,
                     SortLocalSourceState& lstate, DataChunk& chunk) {
  while (true) {
    if (!lstate.scan) {
      if (gstate.enough_rows.load(std::memory_order_relaxed)) {
        return false;
      }
      lstate.part = gstate.next_part.fetch_add(1, std::memory_order_relaxed);
      if (lstate.part >= gstate.parts) {
        return false;
      }
      lstate.scan.emplace(*gstate.merging.merge, lstate.part, lstate.buffers);
    }
    lstate.scan->Forget();
    if (lstate.scan->Next(lstate.gatherer, chunk, gstate.merging.chunk_rows) !=
        0) {
      return true;
    }
    lstate.scan->Finish();
    lstate.scan.reset();
    gstate.FinishPart();
  }
}

static SourceResultType NextChunk(SortGlobalSourceState& gstate,
                                  SortLocalSourceState& lstate,
                                  DataChunk& chunk,
                                  const InterruptState& interrupt) {
  if (!lstate.ahead) {
    return NextRows(gstate, lstate, chunk) ? SourceResultType::HAVE_MORE_OUTPUT
                                           : SourceResultType::FINISHED;
  }
  const auto result = lstate.ahead->Next(chunk, interrupt);
  lstate.part = lstate.ahead->Part();
  if (result == SourceResultType::FINISHED) {
    lstate.ahead.reset();
    gstate.FreeRows();
  }
  return result;
}

SourceResultType Sort::GetData(ExecutionContext&, DataChunk& chunk,
                               OperatorSourceInput& input) const {
  static constexpr idx_t PROGRESS_STEPS = 1024;
  auto& gstate = downCast<SortGlobalSourceState>(input.global_state);
  auto& lstate = downCast<SortLocalSourceState>(input.local_state);
  const auto last_part = lstate.part;
  const auto result = NextChunk(gstate, lstate, chunk, input.interrupt_state);
  if (lstate.part != last_part) {
    lstate.rows_of_part = 0;
  }
  if (result == SourceResultType::HAVE_MORE_OUTPUT) {
    lstate.batch =
      gstate.merging.merge->BatchOf(lstate.part, lstate.rows_of_part);
    lstate.rows_of_part += chunk.size();
  }
  lstate.unreported_rows += chunk.size();
  if (result == SourceResultType::FINISHED ||
      lstate.unreported_rows >= gstate.rows / PROGRESS_STEPS) {
    gstate.given_rows.fetch_add(std::exchange(lstate.unreported_rows, 0),
                                std::memory_order_relaxed);
  }
  return result;
}

ProgressData Sort::GetSinkProgress(const GlobalSinkState& gstate_p,
                                   const ProgressData& source_progress) const {
  const auto& gstate = downCast<SortGlobalSinkState>(gstate_p);
  if (gstate.bound) {
    return source_progress;
  }
  auto progress = source_progress;
  progress.done *= (1 + gstate.sorter.SortedPart()) / 2;
  return gstate.progress.Update(progress);
}

ProgressData Sort::GetProgress(ClientContext&,
                               GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<SortGlobalSourceState>(gstate_p);
  ProgressData progress;
  progress.done =
    static_cast<double>(gstate.given_rows.load(std::memory_order_relaxed));
  progress.total = static_cast<double>(gstate.rows);
  return progress;
}

OperatorPartitionData Sort::GetPartitionData(
  ExecutionContext&, DataChunk&, GlobalSourceState&, LocalSourceState& lstate,
  const OperatorPartitionInfo&) const {
  return OperatorPartitionData(downCast<SortLocalSourceState>(lstate).batch);
}

//===--------------------------------------------------------------------===//
// Non-Standard Interface
//===--------------------------------------------------------------------===//
void Sort::MaterializeColumnData(ExecutionContext& context,
                                 OperatorSourceInput& input) const {
  auto& gstate = downCast<SortGlobalSourceState>(input.global_state);
  if (gstate.materializing.fetch_add(1, std::memory_order_relaxed) >=
      gstate.MaxThreads()) {
    return;
  }
  const auto& types = rows.OutputTypes();
  DataChunk chunk;
  chunk.Initialize(context.client, types);
  auto local_column_data = std::make_unique<BatchedDataCollection>(
    types, &BufferManager::GetBufferManager(context.client));
  while (true) {
    // Check for interrupts since this could be a long-running task
    context.client.InterruptCheck();
    chunk.Reset();
    if (GetData(context, chunk, input) == SourceResultType::FINISHED) {
      break;
    }
    local_column_data->Append(
      chunk, downCast<SortLocalSourceState>(input.local_state).batch);
  }
  const absl::MutexLock guard{gstate.lock};
  if (!gstate.column_data) {
    gstate.column_data = std::move(local_column_data);
  } else {
    gstate.column_data->Merge(*local_column_data);
  }
}

std::unique_ptr<ColumnDataCollection> Sort::GetColumnData(
  OperatorSourceInput& input) const {
  auto& gstate = downCast<SortGlobalSourceState>(input.global_state);
  const absl::MutexLock guard{gstate.lock};
  return gstate.column_data->FetchCollection();
}

std::vector<irs::KeyRange> Sort::GetKeyRanges(GlobalSinkState& sink) const {
  return downCast<SortGlobalSinkState>(sink).sorter.Ranges();
}

std::unique_ptr<irs::SortedRows> Sort::GetSortedRows(
  ClientContext& context, GlobalSinkState& sink,
  std::span<const irs::KeyRange> ranges) const {
  return std::make_unique<irs::SortedRows>(
    context, format, downCast<SortGlobalSinkState>(sink).sorter, ranges);
}

}  // namespace duckdb
