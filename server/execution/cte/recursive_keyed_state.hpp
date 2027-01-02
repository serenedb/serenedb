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

#include <span>

#include "server/execution/cte/recursive_state.hpp"

namespace duckdb {

struct RecursiveCTEKeyDeltaState;
struct AuxiliaryDataSet;
class StringHeap;

//! Turns candidate rows into the normalized key columns and the aggregate
//! inputs of the keyed state. Classification, pre-aggregation and commits each
//! own one, so every path applies the same key normalization.
class RecursiveCTEKeyedCandidateExtractor {
 public:
  RecursiveCTEKeyedCandidateExtractor(ClientContext& context,
                                      const PhysicalRecursiveCTE& op);

  //! The key columns of source, referenced directly or normalized into keys
  void ExtractKeys(DataChunk& source, DataChunk& keys);
  //! The aggregate inputs of source, evaluated into payload; nothing happens
  //! when the aggregates take no inputs
  void EvaluatePayload(DataChunk& source, DataChunk& payload);
  const std::vector<LogicalType>& PayloadTypes() const { return payload_types; }

 private:
  const PhysicalRecursiveCTE& op;
  ExpressionExecutor payload_executor;
  std::unique_ptr<ExpressionExecutor> key_executor;
  std::vector<LogicalType> payload_types;
  //! The raw key columns before normalization
  DataChunk raw_keys;
};

//! The finalized aggregate values of every group, stored in the trailing region
//! of the hash table rows and refreshed by the commit for every touched or new
//! group. Reads gather these values instead of invoking aggregate callbacks, so
//! frozen-state reads stay plain loads. String values live in a
//! shared-ownership heap that emitted vectors reference, so gathers emit the
//! stored strings without copying. Compaction at commit swaps in a fresh heap
//! and migrates every live slot; the old heap stays alive until the last
//! referencing vector releases it.
class RecursiveCTEFinalizedValues {
 public:
  RecursiveCTEFinalizedValues(ClientContext& context,
                              const PhysicalRecursiveCTE& op);

  bool Enabled() const { return enabled; }
  idx_t RegionWidth() const { return region_width; }
  //! Whether the aggregate's finalized value projects from its state instead of
  //! occupying a region slot
  bool IsProjected(idx_t agg_idx) const {
    return projections[agg_idx].IsValid();
  }
  //! Records the trailing region offset and the aggregate state offsets of the
  //! persistent hash table's layout
  void BindLayout(const TupleDataLayout& layout);
  //! Writes finalized values (aggregate order) at addresses[sel[i]] from values
  //! row sel[i]; projected columns need no write, their state already holds the
  //! value
  void Scatter(const Vector& addresses, const SelectionVector& sel, idx_t count,
               DataChunk& values);
  //! Writes candidate rows standing in for finalized values of new groups,
  //! mapping each materialized aggregate to its first input column; valid under
  //! the single-value-identity proof of the candidate-reuse paths
  void ScatterCandidates(const Vector& addresses, const SelectionVector& sel,
                         idx_t count, DataChunk& payload);
  //! Reads finalized values (aggregate order) from addresses[sel[i]] into
  //! values row i
  void Gather(const Vector& addresses, const SelectionVector& sel, idx_t count,
              DataChunk& values);
  //! Reads the finalized value of aggregate agg_idx from addresses[sel[i]] into
  //! target row i
  void GatherColumn(const Vector& addresses, const SelectionVector& sel,
                    idx_t count, idx_t agg_idx, Vector& target);
  //! Reclaims replaced string bytes once they outweigh the live ones; the
  //! caller guarantees no readers
  void MaybeCompact(GroupedAggregateHashTable& target);

 private:
  void ScatterColumns(const Vector& addresses, const SelectionVector& sel,
                      idx_t count, DataChunk& values,
                      const std::vector<idx_t>& source_columns);
  string_t CopyStringToArena(string_t value);

 private:
  Allocator& allocator;
  bool enabled = false;
  bool has_materialized_varchar = false;
  idx_t region_width = 0;
  idx_t region_offset = 0;
  //! Offset of each materialized aggregate's value slot relative to the region
  //! start; validity bytes precede the slots. Projected aggregates hold
  //! DConstants::INVALID_INDEX.
  std::vector<idx_t> value_offsets;
  //! Index of each materialized aggregate's validity byte in the region;
  //! projected aggregates hold DConstants::INVALID_INDEX
  std::vector<idx_t> validity_indexes;
  std::vector<PhysicalType> value_types;
  //! Per aggregate, the plain read of its value from the state; an invalid read
  //! means a region slot
  std::vector<AggregateStateValueRead> projections;
  //! Offset of each aggregate's state within a row, recorded from the bound
  //! layout
  std::vector<idx_t> state_offsets;
  //! The identity mapping, for scattering finalized chunks in aggregate order
  std::vector<idx_t> identity_source_columns;
  //! Per aggregate, the column of its first input in the evaluated payload
  //! chunk; empty unless the candidate-reuse paths are eligible
  std::vector<idx_t> candidate_source_columns;
  //! Shared-ownership storage for non-inlined finalized strings; emitted
  //! vectors hold references to it
  std::shared_ptr<AuxiliaryDataSet> string_arena;
  //! The heap inside string_arena's holder; only the single-threaded commit
  //! writes to it
  optional_ptr<StringHeap> string_heap;
  idx_t string_live_bytes = 0;
  idx_t string_garbage_bytes = 0;
};

enum class RecursiveCTEKeyedSourcePhase : uint8_t {
  PREPARING_ITERATION,
  ITERATING,
  DRAINING_FINAL_STATE,
  FINISHED,
};

//! USING KEY recursion. Every key owns one aggregate state in a shared hash
//! table. Within an iteration the state is read by recurring scans and direct
//! probes, member rows are collected as update candidates, and the commit at
//! the end of the iteration applies them and assembles the next frontier from
//! the keys whose finalized payload changed.
class RecursiveCTEKeyedState : public RecursiveCTEState {
 public:
  RecursiveCTEKeyedState(ClientContext& context,
                         const PhysicalRecursiveCTE& op);
  ~RecursiveCTEKeyedState() override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) override;
  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           OperatorSourceInput& input) override;
  const ColumnDataCollection& CurrentInputTable() const override;
  idx_t RecurringStateRows() const override { return GetHashTable().Count(); }
  idx_t RecurringStateChunks() const override;

  //! Applies the collected update candidates to the keyed state
  void CommitUsingKeyUpdates();
  const RecursiveCTEPartialKeyIndex& GetPartialKeyIndex(
    std::span<const idx_t> key_indices) const;
  GroupedAggregateHashTable& GetHashTable() {
    D_ASSERT(ht);
    return *ht;
  }
  const GroupedAggregateHashTable& GetHashTable() const {
    D_ASSERT(ht);
    return *ht;
  }
  bool CanPreaggregateUsingKey() const { return op.keyed.can_preaggregate; }
  void AppendOutput(DataChunk& chunk);
  void CombineOutput(ColumnDataCollection& output);
  void RegisterLocalPreaggregation(
    std::unique_ptr<GroupedAggregateHashTable> local_ht, idx_t candidate_rows,
    idx_t classification_work_ns, idx_t preaggregation_work_ns);
  //! Result rows from frozen state addresses: gathered from the finalized
  //! values when they are materialized, finalized from the aggregate states
  //! under the lock otherwise
  void FinalizeStateRows(RowOperationsState& row_state, Vector& addresses,
                         DataChunk& keys, DataChunk& aggregates,
                         DataChunk& result);
  bool UsesFinalizedValues() const { return finalized.Enabled(); }
  //! Gathers the finalized values at the addresses and assembles result rows;
  //! no aggregate callbacks run
  void ReadStateRows(const Vector& addresses, DataChunk& keys,
                     DataChunk& aggregates, DataChunk& result);

 private:
  //! Finalizes the aggregate states themselves; the commit uses this to produce
  //! the values it materializes
  void FinalizeStateRowsFromStates(RowOperationsState& row_state,
                                   Vector& addresses, DataChunk& keys,
                                   DataChunk& aggregates, DataChunk& result);
  void FinalizeAggregateRows(RowOperationsState& row_state, Vector& addresses,
                             DataChunk& aggregates, idx_t count);
  void AssembleStateRows(DataChunk& keys, DataChunk& aggregates,
                         DataChunk& result) const;
  template<bool COLLECT_METRICS>
  SourceResultType GetUsingKeyDataInternal(
    ExecutionContext& context, DataChunk& chunk,
    RecursiveCTEGlobalSourceState& source,
    const InterruptState& interrupt_state);
  template<bool COLLECT_METRICS>
  void CommitUsingKeyUpdatesInternal();
  template<bool COLLECT_METRICS>
  void CommitPreaggregatedUsingKeyUpdatesInternal();
  template<bool COLLECT_METRICS>
  void CommitMixedUsingKeyUpdatesInternal(GroupedAggregateHashTable& epoch_ht,
                                          idx_t preaggregated_candidate_count);
  template<bool COLLECT_METRICS>
  void FinishPreaggregatedCommit(GroupedAggregateHashTable& epoch_ht,
                                 idx_t candidate_count, idx_t delta_work_ns);
  template<bool COLLECT_METRICS>
  std::unique_ptr<GroupedAggregateHashTable> PreaggregateUsingKeyUpdates();
  template<bool COLLECT_METRICS, typename AddRows>
  void ForEachUpdate(AddRows&& add_rows);
  template<bool COLLECT_METRICS>
  idx_t AddUpdates(bool allow_candidate_reuse, idx_t& snapshot_work_ns);
  template<bool COLLECT_METRICS>
  void RecordHashCommit(Stopwatch& watch, idx_t snapshot_work_ns);
  idx_t AddToPartialIndexes(DataChunk& keys, const SelectionVector& groups,
                            Vector& addresses, idx_t count);
  idx_t FinalizeUsingKeyUpdates(bool update_partial_indexes);
  std::unique_ptr<GroupedAggregateHashTable> CreateUsingKeyHashTable(
    idx_t region_width = 0) const;
  bool ShouldPreaggregateUsingKeyUpdates(idx_t candidate_count);
  void InitializeIntermediateAppend() {
    intermediate_table.InitializeAppend(intermediate_append_state);
  }
  //! Delta tracking of a commit (physical_recursive_cte_delta.cpp)
  void SnapshotUsingKeyDelta(const Vector& group_addresses,
                             const SelectionVector& new_groups,
                             idx_t new_group_count, idx_t row_count,
                             bool allow_candidate_reuse);
  void SnapshotPreaggregatedUsingKeyDeltaGroups(DataChunk& keys);
  void SnapshotExistingUsingKeyDeltaAddresses(Vector& addresses, idx_t count,
                                              bool defer_append = false);
  //! Appends previous rows for the groups at addresses: from their saved old
  //! values (aggregate order) when given, otherwise captured from their states
  void AppendPreviousUsingKeyDeltaRows(Vector& addresses,
                                       optional_ptr<DataChunk> old_values,
                                       idx_t count);
  void ValidateDeferredUsingKeyCandidateReuse(DataChunk& candidates);
  bool TryReuseChangedGroupCandidates(idx_t candidate_count);
  idx_t FinalizeUsingKeyDelta(bool update_partial_indexes);

 private:
  RecursiveCTEKeyedSourcePhase source_phase =
    RecursiveCTEKeyedSourcePhase::PREPARING_ITERATION;
  std::unique_ptr<GroupedAggregateHashTable> ht;
  std::vector<std::unique_ptr<RecursiveCTEPartialKeyIndex>> partial_key_indexes;
  RecursiveCTEFinalizedValues finalized;
  RecursiveCTEKeyedCandidateExtractor extractor;
  DataChunk payload_rows;
  Vector new_group_addresses;
  SelectionVector new_groups;

  absl::Mutex ht_finalize_lock;
  //! Update candidates collected during an iteration, committed when the
  //! iteration finishes
  ColumnDataCollection intermediate_table;
  ColumnDataAppendState intermediate_append_state;
  ColumnDataAppendState working_append_state;
  std::vector<std::unique_ptr<GroupedAggregateHashTable>> local_preaggregates;
  idx_t local_preaggregate_candidate_count = 0;
  //! Cached chunk for distinct key extraction in the keyed Sink path
  DataChunk distinct_rows;
  //! Cached chunks for source-side hash table scans
  DataChunk update_rows;
  DataChunk source_aggregate_rows;
  DataChunk source_distinct_rows;
  AggregateHTScanState ht_scan_state;

  std::unique_ptr<RecursiveCTEKeyDeltaState> key_delta;
  std::vector<AggregateObject> payload_aggregate_objects;
  Vector preaggregation_hashes;
  std::vector<std::unique_ptr<ExpressionExecutor>> payload_comparison_executors;
};

}  // namespace duckdb
