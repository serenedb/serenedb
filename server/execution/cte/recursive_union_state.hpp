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

#pragma once

#include <absl/base/optimization.h>

#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/cte/recursive_state.hpp"

namespace duckdb {

class RecursiveCTEUnionLocalState;
struct RecursiveCTEDistinctPartition;

enum class RecursiveCTEUnionSourcePhase : uint8_t {
  INITIAL,
  SCANNING,
  ADVANCING,
  FINISHED,
};

class RecursiveCTEUnionGlobalSourceState
  : public RecursiveCTEGlobalSourceState {
 public:
  explicit RecursiveCTEUnionGlobalSourceState(idx_t max_threads_p)
    : max_threads(max_threads_p) {}

  idx_t MaxThreads() override { return max_threads; }

  struct OutputChunk {
    idx_t chunk_index;
    idx_t segment_index;
    idx_t row_index;
  };

  const idx_t max_threads;
  ColumnDataParallelScanState scan;
  irs::TrackedVector<OutputChunk> chunks;
  ABSL_CACHELINE_ALIGNED std::atomic<idx_t> next_chunk{0};
  RecursiveCTEUnionSourcePhase phase ABSL_GUARDED_BY(lock) =
    RecursiveCTEUnionSourcePhase::INITIAL;
  idx_t active_scans ABSL_GUARDED_BY(lock) = 0;
};

class RecursiveCTEUnionLocalSourceState : public LocalSourceState {
 public:
  ColumnDataLocalScanState scan_state;
  RecursiveCTEUnionSourcePhase phase = RecursiveCTEUnionSourcePhase::INITIAL;
};

//! UNION and UNION ALL recursion. The member output of an iteration becomes the
//! next frontier, deduplicated against a distinct hash table for UNION. The
//! iteration output alternates between the operator's working table and an
//! intermediate table, so the frontier the member scans stays intact while the
//! next one is produced.
class RecursiveCTEUnionState : public RecursiveCTEState {
 public:
  RecursiveCTEUnionState(ClientContext& context,
                         const PhysicalRecursiveCTE& op);
  ~RecursiveCTEUnionState() override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) override;
  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           OperatorSourceInput& input) override;
  const ColumnDataCollection& CurrentInputTable() const override;
  idx_t RecurringStateRows() const override;
  idx_t RecurringStateChunks() const override;

  //! Workers append to the shared iteration output when the scheduler decides
  //! against private output collections
  bool UsesLocalUnionAllOutput() const { return use_local_union_all_output; }
  void SetUseLocalUnionAllOutput(bool value) {
    use_local_union_all_output = value;
  }
  void InitializeSharedOutputAppend() {
    CurrentOutputTable().InitializeAppend(CurrentOutputAppendState());
  }
  void AppendOutput(DataChunk& chunk);
  void CombineOutput(ColumnDataCollection& output);
  //! UNION dedup: one serial table until the recursion is wide enough for
  //! partitions
  bool HasDistinctPartitions() const { return !distinct_partitions.empty(); }
  void PromoteDistinctState(ClientContext& context, idx_t partition_count);
  template<typename FindGroups>
  idx_t KeepNewRows(absl::Mutex& lock, DataChunk& chunk,
                    SelectionVector& new_groups, bool record_sink_metrics,
                    FindGroups&& find_groups);
  void SinkSerialDistinct(DataChunk& chunk,
                          RecursiveCTEUnionLocalState& local_state);
  void SinkDistinct(DataChunk& chunk, RecursiveCTEUnionLocalState& local_state,
                    bool emit_rows = true, bool record_sink_metrics = true);

 private:
  ColumnDataCollection& CurrentOutputTable();
  ColumnDataCollection& CurrentInputTable();
  ColumnDataAppendState& CurrentOutputAppendState();
  void AdvanceIterationBuffers() { output_is_working = !output_is_working; }
  void ResetCurrentOutputTableForReuse() {
    CurrentOutputTable().ResetForReuse();
  }
  void RebindRecursiveScans();
  void InitializeOutputScan(RecursiveCTEUnionGlobalSourceState& source);
  void PrepareNextIteration();

 private:
  ColumnDataCollection intermediate_table;
  ColumnDataAppendState intermediate_append_state;
  ColumnDataAppendState working_append_state;
  //! Which of the two output buffers the current iteration writes
  bool output_is_working = false;
  bool use_local_union_all_output = true;
  //! Serial dedup table of UNION recursion before promotion to partitions
  std::unique_ptr<GroupedAggregateHashTable> ht;
  std::vector<std::unique_ptr<RecursiveCTEDistinctPartition>>
    distinct_partitions;
};

}  // namespace duckdb
