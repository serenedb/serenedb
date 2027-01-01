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

#include <absl/cleanup/cleanup.h>

#include <span>

#include "iresearch/types/statistics/hyperloglog.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/aggregate/base_hashtable.hpp"
#include "server/execution/aggregate/clustered.hpp"
#include "server/execution/aggregate/ht_entry.hpp"
#include "server/execution/collection/partitioned_tuple_data.hpp"
#include "server/execution/collection/row_matcher.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/collection/string_references.hpp"
#include "server/execution/collection/tuple_data_iterator.hpp"
#include "server/execution/group_runs.hpp"

namespace duckdb {

class GroupedAggregateHashTable;
class RowBins;

//! GroupedAggregateHashTable is a linear probing HT that is used for computing
//! aggregates
/*!
    GroupedAggregateHashTable is a HT that is used for computing aggregates. It
   takes as input the set of groups and the types of the aggregates to compute
   and stores them in the HT. It uses linear probing for collision resolution.
*/
struct AggregateHTScanState {
 public:
  AggregateHTScanState() {}

  idx_t partition_idx = 0;
  TupleDataScanState scan_states;
};

//! Scratch shared by mutable append probes and task-local read-only lookups.
struct AggregateHTProbeState {
 public:
  AggregateHTProbeState()
    : hashes(LogicalType::HASH),
      ht_offsets(LogicalType::UBIGINT),
      hash_salts(LogicalType::HASH),
      addresses(LogicalType::POINTER),
      group_compare_vector(STANDARD_VECTOR_SIZE),
      no_match_vector(STANDARD_VECTOR_SIZE) {}

  Vector hashes;
  Vector ht_offsets;
  Vector hash_salts;
  Vector addresses;
  SelectionVector group_compare_vector;
  SelectionVector no_match_vector;
  DataChunk group_chunk;
  optional_ptr<const GroupedAggregateHashTable> owner;
  bool initialized = false;
};

//! Task-local scratch state for read-only group lookups.
struct AggregateHTLookupState : public AggregateHTProbeState {
 public:
  AggregateHTLookupState() : missing_vector(STANDARD_VECTOR_SIZE) {}

  SelectionVector missing_vector;
  TupleDataChunkState chunk_state;
  RowMatcher row_matcher;
  std::vector<TupleDataGatherFunction> gather_functions;
};

class GroupedAggregateHashTable : public BaseAggregateHashTable {
 public:
  class PartitionChunks {
   public:
    PartitionChunks(GroupedAggregateHashTable& ht,
                    std::unique_ptr<TupleDataCollection>& data,
                    ValidityMask& alive, bool keep_pinned = false);
    ~PartitionChunks();

    static idx_t SliceBits(const TupleDataLayout& layout, idx_t rows,
                           idx_t table_groups, idx_t max_slice_bits);
    void Slice(idx_t slice_bits, idx_t radix_bits,
               optional_ptr<const RowBins> bins = nullptr);
    void AddUnfinished(RowBins& bins);
    bool Next();
    void NextRound();
    idx_t Finish();

    void LocateRows() { current->LocateRows(scan_state); }
    TupleDataCollection& Collection() { return *current; }
    Vector& RowLocations() { return scan_state.chunk_state.row_locations; }
    const data_ptr_t* Rows() const {
      return FlatVector::GetData<data_ptr_t>(
        scan_state.chunk_state.row_locations);
    }
    idx_t Count() const { return chunk_count; }
    idx_t Offset() const { return row_offset - chunk_count; }
    bool Sliced() const { return static_cast<bool>(slices); }
    idx_t PendingRows() const { return RowCount() - row_offset; }
    idx_t UnfinishedRows() const { return RowCount() - slice_offset; }
    idx_t FinishedRows() const { return slice_offset; }
    idx_t FinishedGroups() const { return group_count; }

   private:
    idx_t RowCount() const { return slices ? slices->Count() : data->Count(); }
    idx_t SliceCount() const { return slices ? slices->PartitionCount() : 1; }
    TupleDataCollection& SliceAt(const idx_t idx) {
      return slices ? *slices->GetPartitions()[idx] : *data;
    }
    void ClearTable();
    bool StartSlice();
    void EndSlice();

    GroupedAggregateHashTable& ht;
    std::unique_ptr<TupleDataCollection>& data;
    ValidityMask& alive;
    std::unique_ptr<PartitionedTupleData> slices;
    optional_ptr<TupleDataCollection> current;
    TupleDataScanState scan_state;
    idx_t chunk_count = 0;
    idx_t slice_idx = 0;
    idx_t row_offset = 0;
    idx_t slice_offset = 0;
    idx_t slice_chunks = 0;
    idx_t group_count = 0;
    const bool keep_pinned;
    bool rescans = false;
  };

  GroupedAggregateHashTable(
    ClientContext& context, Allocator& allocator,
    std::vector<LogicalType> group_types,
    std::vector<LogicalType> payload_types,
    std::span<BoundAggregateExpression* const> aggregates,
    idx_t initial_capacity = InitialCapacity(), idx_t radix_bits = 0,
    TupleDataValidityType group_validity =
      TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  GroupedAggregateHashTable(ClientContext& context, Allocator& allocator,
                            std::vector<LogicalType> group_types,
                            std::vector<LogicalType> payload_types,
                            std::vector<AggregateObject> aggregates,
                            idx_t initial_capacity = InitialCapacity(),
                            idx_t radix_bits = 0,
                            TupleDataValidityType group_validity =
                              TupleDataValidityType::CAN_HAVE_NULL_VALUES,
                            idx_t trailing_region_width = 0);
  GroupedAggregateHashTable(ClientContext& context, Allocator& allocator,
                            std::vector<LogicalType> group_types,
                            TupleDataValidityType group_validity =
                              TupleDataValidityType::CAN_HAVE_NULL_VALUES);
  ~GroupedAggregateHashTable() override;

 public:
  //! The hash table load factor, when a resize is triggered
  static constexpr double LOAD_FACTOR = 1.5;

  //! Get the layout of this HT
  std::shared_ptr<TupleDataLayout> GetLayoutPtr() {
    return partitioned_data->GetLayoutPtr();
  }
  const TupleDataLayout& GetLayout() const {
    return partitioned_data->GetLayout();
  }
  //! Number of groups in the HT
  idx_t Count() const { return count; }
  //! Initial capacity of the HT
  static idx_t InitialCapacity() { return STANDARD_VECTOR_SIZE * 2ULL; }
  //! Capacity that can hold 'count' entries without resizing
  static idx_t GetCapacityForCount(idx_t count);
  static idx_t GetRoomyCapacity(idx_t count, idx_t cached_bytes);
  //! Current capacity of the HT
  idx_t Capacity() const { return capacity; }
  //! Threshold at which to resize the HT
  idx_t ResizeThreshold() const { return ResizeThreshold(Capacity()); }
  static idx_t ResizeThreshold(const idx_t capacity) {
    return LossyNumericCast<idx_t>(static_cast<double>(capacity) / LOAD_FACTOR);
  }
  static idx_t RoomyThreshold(idx_t capacity, idx_t cached_bytes);

  //! Add the given data to the HT, computing the aggregates grouped by the
  //! data in the group chunk. When resize = true, aggregates will not be
  //! computed but instead just assigned.
  idx_t AddChunk(DataChunk& groups, DataChunk& payload,
                 const std::vector<idx_t>& filter);
  idx_t AddChunk(DataChunk& groups, Vector& group_hashes, DataChunk& payload,
                 const std::vector<idx_t>& filter);
  idx_t AddChunk(DataChunk& groups, GroupRuns& runs, Vector& run_hashes,
                 DataChunk& payload, const std::vector<idx_t>& filter);
  idx_t AddChunk(DataChunk& groups, DataChunk& payload, AggregateType filter);
  //! Adds a chunk and invokes a callback with stable row-start addresses before
  //! updating the aggregate states.
  template<typename BEFORE_UPDATE>
  idx_t AddChunk(DataChunk& groups, DataChunk& payload, AggregateType filter,
                 const BEFORE_UPDATE& before_update) {
    if (groups.size() == 0) {
      return 0;
    }
    sink_count += groups.size();
    const auto new_group_count =
      FindOrCreateGroups(groups, state.addresses, state.new_groups);
    before_update(state.addresses, state.new_groups, new_group_count);
    UpdateFoundGroups(payload, AggregatesOf(filter), groups.size());
    return new_group_count;
  }
  //! Adds a chunk and returns the stable row-start addresses and input indexes
  //! of newly created groups.
  idx_t AddChunkAndGetNewGroups(DataChunk& groups, DataChunk& payload,
                                AggregateType filter,
                                Vector& new_group_addresses,
                                SelectionVector& new_groups_out);
  static bool MayBeCompressed(const DataChunk& groups);
  optional_idx TryAddCompressedGroups(DataChunk& groups, DataChunk& payload,
                                      const std::vector<idx_t>& filter);
  optional_idx TryAddDictionaryGroups(DataChunk& groups, DataChunk& payload,
                                      const std::vector<idx_t>& filter);
  optional_idx TryAddDictionaryCombinationGroups(
    DataChunk& groups, DataChunk& payload, const std::vector<idx_t>& filter);
  optional_idx TryAddConstantGroups(DataChunk& groups, DataChunk& payload,
                                    const std::vector<idx_t>& filter);
  void KeepNewRows(const bool keep) { keeps_new_rows = keep; }
  std::span<data_ptr_t> NewRows() { return new_rows; }
  void ForgetNewRows() {
    new_rows.clear();
    new_rows_repeat = false;
  }
  void ForgetNewestRows(const idx_t count) {
    new_rows.resize(new_rows.size() - count);
  }
  void RenewRows() {
    new_rows = AllRows();
    new_rows_repeat = new_rows.size() != Count();
  }
  bool MayRepeatNewRows() const { return skip_lookups || new_rows_repeat; }
  template<typename VISIT>
  void VisitRows(VISIT&& visit) {
    partitioned_data->FlushAppendState(partitioned_append);
    for (auto& rows : partitioned_data->GetPartitions()) {
      if (rows->Count() == 0) {
        continue;
      }
      TupleDataChunkIterator iterator(
        *rows, TupleDataPinProperties::ALREADY_PINNED, false);
      do {
        visit(*rows, iterator.GetChunkState().row_locations,
              iterator.GetCurrentChunkCount());
      } while (iterator.Next());
    }
  }
  template<typename VISIT>
  void GiveRows(VISIT&& visit) {
    const auto has_destructor = layout_ptr->HasDestructor();
    const auto given = AcquirePartitionedData();
    for (auto& rows : given->GetPartitions()) {
      if (rows->Count() == 0) {
        continue;
      }
      idx_t given_chunks = 0;
      absl::Cleanup destroy_rest = [&] {
        if (has_destructor) {
          rows->RemoveFirstChunks(given_chunks);
          DestroyStates(state.row_state, *rows, 0, 0, nullptr);
        }
      };
      TupleDataChunkIterator iterator(
        *rows, TupleDataPinProperties::DESTROY_AFTER_DONE, false);
      auto& locations = iterator.GetChunkState().row_locations;
      do {
        visit(*rows, locations, iterator.GetCurrentChunkCount());
        if (has_destructor) {
          RowOperations::DestroyStates(state.row_state, *layout_ptr, locations);
        }
        given_chunks++;
      } while (iterator.Next());
    }
  }
  hash_t HashOf(const const_data_ptr_t row) const {
    return Load<hash_t>(row + hash_offset);
  }

  //! Fetch the aggregates for specific groups from the HT and place them in the
  //! result
  void FetchAggregates(DataChunk& groups, DataChunk& result);

  static std::vector<column_t> GroupColumns(const TupleDataLayout& layout);
  void InitializeScan(AggregateHTScanState& scan_state);
  //! Scans group columns without reading or finalizing aggregate states.
  bool ScanGroups(AggregateHTScanState& scan_state, DataChunk& distinct_rows);
  bool Scan(AggregateHTScanState& scan_state, DataChunk& distinct_rows,
            DataChunk& payload_rows);

  //! Finds or creates groups in the hashtable using the specified group keys.
  //! The addresses vector will be filled with pointers to the groups in the
  //! hash table, and the new_groups selection vector will point to the newly
  //! created groups. The return value is the amount of newly created groups.
  idx_t FindOrCreateGroups(DataChunk& groups, Vector& group_hashes,
                           Vector& addresses_out,
                           SelectionVector& new_groups_out) {
    return FindOrCreateGroupsInternal(groups, group_hashes, addresses_out,
                                      new_groups_out);
  }
  idx_t FindOrCreateGroups(DataChunk& groups, Vector& addresses_out,
                           SelectionVector& new_groups_out) {
    groups.Hash(state.hashes);
    return FindOrCreateGroups(groups, state.hashes, addresses_out,
                              new_groups_out);
  }
  void FindOrCreateGroups(DataChunk& groups, Vector& addresses_out);
  //! Finds existing groups without changing the hash table. Returns the number
  //! of matches and writes input-row indexes to found_groups_out. Matching row
  //! addresses are stored at their input-row indexes in state.addresses.
  idx_t LookupGroups(DataChunk& groups, AggregateHTLookupState& state,
                     SelectionVector& found_groups_out) const;
  //! Gathers matched group values from state.addresses in the order specified
  //! by found_groups.
  void GatherGroups(AggregateHTLookupState& state,
                    const SelectionVector& found_groups, idx_t found_count,
                    DataChunk& result) const;
  //! Gathers group values from arbitrary row-start addresses.
  void GatherGroups(AggregateHTLookupState& state, Vector& addresses,
                    const SelectionVector& groups, idx_t group_count,
                    DataChunk& result) const;

  const PartitionedTupleData& GetPartitionedData() const {
    return *partitioned_data;
  }
  std::unique_ptr<PartitionedTupleData> AcquirePartitionedData(
    std::unique_ptr<PartitionedTupleData> replacement = nullptr);
  std::unique_ptr<PartitionedTupleData> TakePinnedData();
  void Abandon();
  void Abandon(idx_t capacity);
  void Repartition(TupleDataPinProperties properties =
                     TupleDataPinProperties::UNPIN_AFTER_DONE);
  std::shared_ptr<ArenaAllocator> GetAggregateAllocator() {
    return aggregate_allocator;
  }
  void ReferToStrings();
  void DropStringReferences();
  StringReferences& GetStringReferences() { return string_references; }

  //! Resize the HT to the specified size. Must be larger than the current size.
  void Resize(idx_t size);
  //! Resets the pointer table of the HT to all 0's
  void ClearPointerTable() { std::fill_n(entries, capacity, ht_entry_t()); }
  std::vector<data_ptr_t> AllRows();
  void KeepRows(const data_ptr_t* rows, idx_t row_count, idx_t new_capacity);
  std::span<const data_t> OldestRows();
  void AppendRows(TupleDataChunkState& input, data_ptr_t* rows,
                  idx_t row_count);
  void CompactRows(TupleDataChunkState& input, data_ptr_t* rows,
                   idx_t row_count, idx_t new_capacity);
  void CopyRows(data_ptr_t* rows, idx_t row_count);
  //! Set the radix bits for this HT
  void SetRadixBits(idx_t radix_bits_p) { radix_bits = radix_bits_p; }
  //! Get the radix bits for this HT
  idx_t GetRadixBits() const { return radix_bits; }
  //! Get the total number of tuples sunk into this HT
  idx_t GetSinkCount() const { return sink_count; }
  idx_t GetLookupCount() const { return lookup_count; }
  //! Get the total number of tuples materialized currently in this HT
  idx_t GetMaterializedCount() const { return partitioned_data->Count(); }
  void SkipLookups(bool skip = true) { skip_lookups = skip; }
  bool SkipsLookups() const { return skip_lookups; }
  void KeepLookups(bool keep) { keeps_lookups = keep; }
  idx_t GroupRows(data_ptr_t rows[], idx_t max_count) const;
  //! Enable/disable HLL
  void EnableHLL(bool enable) { enable_hll = enable; }
  //! Get HLL count
  idx_t GetHLLUpperBound() const;

  //! Executes the filter(if any) and update the aggregates
  void Combine(GroupedAggregateHashTable& other);
  //! Combines the data into this HT - combined_chunks (if set) is incremented
  //! for every combined chunk
  void Combine(TupleDataCollection& other_data,
               optional_ptr<std::atomic<idx_t>> combined_chunks = nullptr);
  void AdoptAllocators(GroupedAggregateHashTable& other);
  void MergeRows(const TupleDataCollection& source,
                 std::vector<data_ptr_t>& rows);
  void MergeRows(const TupleDataCollection& source, std::span<data_ptr_t> added,
                 idx_t count, std::vector<data_ptr_t>& groups);
  void CombineRows(TupleDataCollection& source, Vector& row_locations,
                   const SelectionVector& sel, idx_t count, ValidityMask& alive,
                   idx_t offset);
  void DropRows(const data_ptr_t rows[], const validity_t dropped[],
                idx_t count, ValidityMask& alive, idx_t offset);
  const data_ptr_t* CombinedGroups() const {
    return FlatVector::GetData<data_ptr_t>(merge_buffers->addresses);
  }
  const data_ptr_t* CombinedRows() const {
    return merge_buffers->combined_rows;
  }
  static void DestroyStates(RowOperationsState& row_state,
                            TupleDataCollection& data, idx_t chunk_from,
                            idx_t row_offset,
                            optional_ptr<const ValidityMask> alive);
  static void DestroyStates(PartitionedTupleData& data);
  static idx_t SelectAlive(const ValidityMask& alive, idx_t row_offset,
                           const data_ptr_t locations[], idx_t count,
                           data_ptr_t alive_locations[]);
  //! Reset the HT for a new execution while reusing internal allocations where
  //! possible
  void ResetForNewIteration(idx_t radix_bits);

 private:
  ClientContext& context;
  //! Zeroes the layout's trailing region of freshly created rows so owners find
  //! defined bytes
  void ZeroTrailingRegion(Vector& row_locations, idx_t count) const;
  //! Efficiently matches groups
  RowMatcher row_matcher;

  struct AggregateDictionaryState {
    AggregateDictionaryState()
      : hashes(LogicalType::HASH),
        new_dictionary_pointers(LogicalType::POINTER),
        unique_entries(STANDARD_VECTOR_SIZE) {}

    //! The current dictionary vector id (if any)
    std::string dictionary_id;
    std::string combined_id;
    SelectionVector combined_entries;
    DataChunk unique_values;
    Vector hashes;
    Vector new_dictionary_pointers;
    SelectionVector unique_entries;
    std::unique_ptr<Vector> dictionary_addresses;
    std::unique_ptr<bool[]> found_entry;
    idx_t capacity = 0;
    //! Cumulative count of dict slots added to found_entry under the current
    //! id; the unique-entries walk is skipped once it reaches dict_size.
    idx_t resolved_count = 0;
    //! For the clustered-aggregate fast path: track whether every state pointer
    //! added to this dictionary shares the same high (64 - SLOT_GID_BITS) bits.
    //! The clustered path stores only the low SLOT_GID_BITS of each pointer, so
    //! if any two pointers differ in their high bits we cannot reuse the
    //! truncated form to disambiguate them and must fall back to scatter.
    //! address_high_bits starts at the sentinel ~0 ("no address seen yet"); a
    //! real high-bits value always has its low SLOT_GID_BITS cleared so ~0
    //! cannot collide with a valid value.
    uint64_t address_high_bits = ~uint64_t(0);
    bool address_high_bits_uniform = true;
  };

  //! The number of radix bits to partition by
  idx_t radix_bits;
  //! The data of the HT
  std::unique_ptr<PartitionedTupleData> partitioned_data;
  PartitionedTupleDataAppendState partitioned_append;
  StringReferences string_references;

  //! Predicates for matching groups (always ExpressionType::COMPARE_EQUAL)
  std::vector<ExpressionType> predicates;

  //! The number of groups in the HT
  idx_t count;
  //! The capacity of the HT. This can be increased using
  //! GroupedAggregateHashTable::Resize
  idx_t capacity;
  //! The hash map (pointer table) of the HT: allocated data and pointer into it
  AllocatedData hash_map;
  ht_entry_t* entries;
  //! Offset of the hash column in the rows
  idx_t hash_offset;
  //! Bitmask for getting relevant bits from the hashes to determine the
  //! position
  hash_t bitmask;

  //! How many tuples went into this HT (before de-duplication)
  idx_t sink_count;
  idx_t lookup_count = 0;
  //! If true, we just append, skipping HT lookups
  bool skip_lookups;
  bool keeps_lookups = false;
  bool adopted_rows;
  bool keeps_new_rows = false;
  bool new_rows_repeat = false;
  //! Whether to enable HLL counting the hashes
  bool enable_hll;
  //! The associated HLL
  HyperLogLog hll;
  std::vector<data_ptr_t> new_rows;

  //! The active arena allocator used by the aggregates for their internal state
  std::shared_ptr<ArenaAllocator> aggregate_allocator;
  //! Owning arena allocators that this HT has data from
  std::vector<std::shared_ptr<ArenaAllocator>> stored_allocators;

  //! Append state
  struct AggregateHTAppendState : public AggregateHTProbeState {
    explicit AggregateHTAppendState(ArenaAllocator& allocator)
      : new_groups(STANDARD_VECTOR_SIZE), row_state(allocator) {}

    SelectionVector new_groups;
    AggregateDictionaryState dict_state;

    GroupRuns runs;

    RowOperationsState row_state;
  } state;

  ClusteredAggrState clustered_state;

 private:
  //! Disabled the copy constructor
  GroupedAggregateHashTable(const GroupedAggregateHashTable&) = delete;
  //! Destroy the HT
  void Destroy();
  void DestroyUncommitted(PartitionedTupleDataAppendState& append_state);

  //! Initializes the PartitionedTupleData
  void InitializePartitionedData();
  void AppendGroups(const SelectionVector& sel, idx_t count);
  //! Apply bitmask to get the entry in the HT
  inline idx_t ApplyBitMask(hash_t hash) const { return hash & bitmask; }
  void InsertRow(data_ptr_t row_location);
  struct RowKeys {
    explicit RowKeys(const TupleDataLayout& layout);
    bool AreEqual(const_data_ptr_t row, const_data_ptr_t other) const;

    struct Word {
      idx_t offset;
      uint64_t mask;
    };
    std::vector<Word> words;
    std::vector<idx_t> texts;
    bool compare_by_bytes = true;
  };
  struct MergeBuffers {
    explicit MergeBuffers(const TupleDataLayout& layout);

    const RowKeys keys;
    std::vector<column_t> group_columns;
    DataChunk groups;
    TupleDataChunkState gather_state;
    Vector hashes;
    Vector addresses;
    Vector sources;
    Vector targets;
    SelectionVector new_groups;
    SelectionVector selected;
    data_ptr_t rows[STANDARD_VECTOR_SIZE];
    const data_ptr_t* combined_rows = nullptr;
  };
  std::unique_ptr<MergeBuffers> merge_buffers;
  MergeBuffers& Buffers();
  void GatherRows(const TupleDataCollection& source, Vector& row_locations,
                  const SelectionVector& sel, idx_t count);
  void AdoptRows(std::span<const data_ptr_t> rows, idx_t row_count);
  idx_t MergeChunk(const TupleDataCollection& source,
                   std::span<data_ptr_t> added, idx_t count,
                   data_ptr_t* kept_rows);
  template<bool SPARSE>
  void CombineRowsAt(const data_ptr_t rows[], idx_t count,
                     const sel_t positions[], ValidityMask& alive,
                     idx_t offset);
  void DestroySources(idx_t count);
  static idx_t SelectRows(const validity_t mask[], idx_t count,
                          const data_ptr_t rows[], SelectionVector& sel,
                          data_ptr_t selected[]);
  //! Reinserts tuples (triggered by Resize)
  void ReinsertTuples(PartitionedTupleData& data);
  void ReinsertEntries(const ht_entry_t* old_entries, idx_t old_capacity);

  template<typename SLICE>
  optional_idx AddDictionaryGroups(DataChunk& groups, DataChunk& payload,
                                   const std::vector<idx_t>& filter,
                                   idx_t dict_size,
                                   const std::string& dictionary_id,
                                   const SelectionVector& offsets,
                                   const SLICE& slice);

  std::vector<idx_t> AggregatesOf(AggregateType type) const;
  void UpdateFoundGroups(DataChunk& payload, const std::vector<idx_t>& filter,
                         idx_t count);
  void UpdateAggregates(DataChunk& payload, const std::vector<idx_t>& filter,
                        idx_t count, bool ht_offsets_valid = true);
  bool UpdateAggregatesClustered(DataChunk& payload,
                                 const std::vector<idx_t>& filter, idx_t count,
                                 bool ht_offsets_valid);

  //! Does the actual group matching / creation
  idx_t FindOrCreateGroupsInternal(DataChunk& groups, Vector& group_hashes,
                                   Vector& addresses,
                                   SelectionVector& new_groups,
                                   const data_ptr_t* adopt_rows = nullptr);
  void InitializeLookupState(AggregateHTLookupState& lookup_state) const;

  //! Verify the pointer table of the HT
  void Verify();
};

}  // namespace duckdb
