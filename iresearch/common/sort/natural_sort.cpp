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

#include "iresearch/common/sorting/natural_sort.hpp"
#include "iresearch/utils/down_cast.hpp"

#include <absl/synchronization/mutex.h>

#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// NaturalSortGroup
//===--------------------------------------------------------------------===//
class NaturalSortGroup {
 public:
  explicit NaturalSortGroup(ClientContext& client);

  std::atomic<idx_t> count;

  std::unique_ptr<ColumnDataCollection> columns;
  std::atomic<idx_t> get_columns;
};

NaturalSortGroup::NaturalSortGroup(ClientContext& client)
  : count(0), get_columns(0) {}

//===--------------------------------------------------------------------===//
// NaturalSortGlobalSinkState
//===--------------------------------------------------------------------===//
class NaturalSortGlobalSinkState : public GlobalSinkState {
 public:
  using HashGroupPtr = std::unique_ptr<NaturalSortGroup>;

  NaturalSortGlobalSinkState(ClientContext& client,
                             const NaturalSort& natural_sort);

  ProgressData GetSinkProgress(ClientContext& context,
                               const ProgressData source_progress) const;

  //! System and query state
  const NaturalSort& natural_sort;

  //! Combined rows
  mutable absl::Mutex lock;
  HashGroupPtr hash_group;

  // Threading
  std::atomic<idx_t> count;
};

NaturalSortGlobalSinkState::NaturalSortGlobalSinkState(
  ClientContext& client, const NaturalSort& natural_sort)
  : natural_sort(natural_sort), count(0) {}

ProgressData NaturalSortGlobalSinkState::GetSinkProgress(
  ClientContext& client, const ProgressData source) const {
  // there is nothing to sort
  return source;
}

SinkFinalizeType NaturalSort::Finalize(
  ClientContext& client, OperatorSinkFinalizeInput& finalize) const {
  auto& gsink = downCast<NaturalSortGlobalSinkState>(finalize.global_state);

  // Did we get any data?
  return gsink.count ? SinkFinalizeType::READY
                     : SinkFinalizeType::NO_OUTPUT_POSSIBLE;
}

ProgressData NaturalSort::GetSinkProgress(ClientContext& client,
                                          GlobalSinkState& gstate,
                                          const ProgressData source) const {
  auto& gsink = downCast<NaturalSortGlobalSinkState>(gstate);
  return gsink.GetSinkProgress(client, source);
}

//===--------------------------------------------------------------------===//
// NaturalSortLocalSinkState
//===--------------------------------------------------------------------===//
class NaturalSortLocalSinkState : public LocalSinkState {
 public:
  NaturalSortLocalSinkState(ExecutionContext& context,
                            const NaturalSort& natural_sort);

  //! Global state
  const NaturalSort& natural_sort;

  //! Merge the state into the global state.
  void Combine(ExecutionContext& context);

  // OVER() (no sorting)
  std::unique_ptr<ColumnDataCollection> unsorted;
  ColumnDataAppendState unsorted_append;
};

NaturalSortLocalSinkState::NaturalSortLocalSinkState(
  ExecutionContext& context, const NaturalSort& natural_sort)
  : natural_sort(natural_sort) {
  unsorted = std::make_unique<ColumnDataCollection>(context.client,
                                                    natural_sort.payload_types);
  unsorted->InitializeAppend(unsorted_append);
}

SinkResultType NaturalSort::Sink(ExecutionContext& context,
                                 DataChunk& input_chunk,
                                 OperatorSinkInput& sink) const {
  auto& gstate = downCast<NaturalSortGlobalSinkState>(sink.global_state);
  auto& lstate = downCast<NaturalSortLocalSinkState>(sink.local_state);
  gstate.count += input_chunk.size();

  lstate.unsorted->Append(lstate.unsorted_append, input_chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType NaturalSort::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& combine) const {
  auto& gstate = downCast<NaturalSortGlobalSinkState>(combine.global_state);
  auto& lstate = downCast<NaturalSortLocalSinkState>(combine.local_state);

  // Only one partition, so need a global lock.
  absl::MutexLock glock(gstate.lock);
  auto& hash_group = gstate.hash_group;
  if (hash_group) {
    auto& unsorted = *hash_group->columns;
    if (lstate.unsorted) {
      hash_group->count += lstate.unsorted->Count();
      unsorted.Combine(*lstate.unsorted);
      lstate.unsorted.reset();
    }
  } else {
    hash_group = std::make_unique<NaturalSortGroup>(context.client);
    hash_group->columns = std::move(lstate.unsorted);
    hash_group->count += hash_group->columns->Count();
  }
  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// NaturalSortGlobalSourceState
//===--------------------------------------------------------------------===//
class NaturalSortGlobalSourceState : public GlobalSourceState {
 public:
  using ChunkRow = NaturalSort::ChunkRow;
  using ChunkRows = NaturalSort::ChunkRows;

  NaturalSortGlobalSourceState(ClientContext& client,
                               NaturalSortGlobalSinkState& gsink);

  NaturalSortGlobalSinkState& gsink;
  ChunkRows chunk_rows;
};

NaturalSortGlobalSourceState::NaturalSortGlobalSourceState(
  ClientContext& client, NaturalSortGlobalSinkState& gsink)
  : gsink(gsink) {
  if (!gsink.count) {
    return;
  }

  // One unsorted group. We have the count and chunks.
  ChunkRow chunk_row;

  auto& hash_group = gsink.hash_group;
  if (hash_group) {
    chunk_row.count = hash_group->count;
    chunk_row.chunks = hash_group->columns->ChunkCount();
  }

  chunk_rows.emplace_back(chunk_row);
}

//===--------------------------------------------------------------------===//
// NaturalSort
//===--------------------------------------------------------------------===//
NaturalSort::NaturalSort(const Types& input_types)
  : SortStrategy(input_types) {}

std::unique_ptr<GlobalSinkState> NaturalSort::GetGlobalSinkState(
  ClientContext& client) const {
  return std::make_unique<NaturalSortGlobalSinkState>(client, *this);
}

std::unique_ptr<LocalSinkState> NaturalSort::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<NaturalSortLocalSinkState>(context, *this);
}

std::unique_ptr<GlobalSourceState> NaturalSort::GetGlobalSourceState(
  ClientContext& client, GlobalSinkState& sink) const {
  return std::make_unique<NaturalSortGlobalSourceState>(
    client, downCast<NaturalSortGlobalSinkState>(sink));
}

std::unique_ptr<LocalSourceState> NaturalSort::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<LocalSourceState>();
}

const NaturalSort::ChunkRows& NaturalSort::GetHashGroups(
  GlobalSourceState& gstate) const {
  auto& gsource = downCast<NaturalSortGlobalSourceState>(gstate);
  return gsource.chunk_rows;
}

SourceResultType NaturalSort::MaterializeColumnData(
  ExecutionContext& execution, idx_t hash_bin,
  OperatorSourceInput& source) const {
  D_ASSERT(hash_bin == 0);
  auto& gsource = downCast<NaturalSortGlobalSourceState>(source.global_state);
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_group;

  // Hack: Only report finished for the first call
  return hash_group.get_columns++ ? SourceResultType::HAVE_MORE_OUTPUT
                                  : SourceResultType::FINISHED;
}

NaturalSort::HashGroupPtr NaturalSort::GetColumnData(
  idx_t hash_bin, OperatorSourceInput& source) const {
  auto& gsource = downCast<NaturalSortGlobalSourceState>(source.global_state);
  auto& gsink = gsource.gsink;
  auto& hash_group = *gsink.hash_group;

  // OVER()
  D_ASSERT(hash_bin == 0);
  return std::move(hash_group.columns);
}

SourceResultType NaturalSort::MaterializeSortedRun(
  ExecutionContext& context, idx_t hash_bin,
  OperatorSourceInput& source) const {
  throw InternalException("NaturalSort does not implement sorted runs.");
}

NaturalSort::SortedRunPtr NaturalSort::GetSortedRun(
  ClientContext& client, idx_t hash_bin, OperatorSourceInput& source) const {
  throw InternalException("NaturalSort does not implement sorted runs.");
}

}  // namespace duckdb
