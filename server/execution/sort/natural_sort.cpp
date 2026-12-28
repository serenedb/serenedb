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

#include "server/execution/sort/natural_sort.hpp"

#include <absl/synchronization/mutex.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class NaturalSortGlobalSinkState : public GlobalSinkState {
 public:
  idx_t Count() const { return columns ? columns->Count() : 0; }

  //! Combined rows
  absl::Mutex lock;
  std::unique_ptr<ColumnDataCollection> columns;
};

class NaturalSortLocalSinkState : public LocalSinkState {
 public:
  NaturalSortLocalSinkState(ClientContext& client,
                            const NaturalSort::Types& types)
    : columns(std::make_unique<ColumnDataCollection>(client, types)) {
    columns->InitializeAppend(append);
  }

  std::unique_ptr<ColumnDataCollection> columns;
  ColumnDataAppendState append;
};

std::unique_ptr<GlobalSinkState> NaturalSort::GetGlobalSinkState(
  ClientContext&) const {
  return std::make_unique<NaturalSortGlobalSinkState>();
}

std::unique_ptr<LocalSinkState> NaturalSort::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<NaturalSortLocalSinkState>(context.client,
                                                     payload_types);
}

SinkResultType NaturalSort::Sink(ExecutionContext&, DataChunk& input_chunk,
                                 OperatorSinkInput& sink) const {
  auto& lstate = downCast<NaturalSortLocalSinkState>(sink.local_state);
  lstate.columns->Append(lstate.append, input_chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType NaturalSort::Combine(
  ExecutionContext&, OperatorSinkCombineInput& combine) const {
  auto& gstate = downCast<NaturalSortGlobalSinkState>(combine.global_state);
  auto& lstate = downCast<NaturalSortLocalSinkState>(combine.local_state);

  // Only one partition, so need a global lock.
  absl::MutexLock glock(gstate.lock);
  if (gstate.columns) {
    gstate.columns->Combine(*lstate.columns);
  } else {
    gstate.columns = std::move(lstate.columns);
  }
  return SinkCombineResultType::FINISHED;
}

SinkFinalizeType NaturalSort::Finalize(
  ClientContext&, OperatorSinkFinalizeInput& finalize) const {
  auto& gsink = downCast<NaturalSortGlobalSinkState>(finalize.global_state);

  // Did we get any data?
  return gsink.Count() ? SinkFinalizeType::READY
                       : SinkFinalizeType::NO_OUTPUT_POSSIBLE;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class NaturalSortGlobalSourceState : public GlobalSourceState {
 public:
  explicit NaturalSortGlobalSourceState(NaturalSortGlobalSinkState& gsink)
    : gsink(gsink) {
    // One unsorted group. We have the count and chunks.
    if (gsink.Count()) {
      chunk_rows.push_back({gsink.columns->ChunkCount(), gsink.Count()});
    }
  }

  NaturalSortGlobalSinkState& gsink;
  NaturalSort::ChunkRows chunk_rows;
};

NaturalSort::NaturalSort(const Types& input_types)
  : SortStrategy(input_types) {}

std::unique_ptr<GlobalSourceState> NaturalSort::GetGlobalSourceState(
  ClientContext&, GlobalSinkState& sink) const {
  return std::make_unique<NaturalSortGlobalSourceState>(
    downCast<NaturalSortGlobalSinkState>(sink));
}

const NaturalSort::ChunkRows& NaturalSort::GetChunkRows(
  GlobalSourceState& gstate) const {
  return downCast<NaturalSortGlobalSourceState>(gstate).chunk_rows;
}

NaturalSort::HashGroupPtr NaturalSort::GetColumnData(
  idx_t hash_bin, OperatorSourceInput& source) const {
  // OVER()
  D_ASSERT(hash_bin == 0);
  return std::move(
    downCast<NaturalSortGlobalSourceState>(source.global_state).gsink.columns);
}

}  // namespace duckdb
