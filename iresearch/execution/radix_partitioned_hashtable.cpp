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

#include "iresearch/execution/radix_partitioned_hashtable.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <bit>
#include <numeric>

#include "iresearch/common/enums/debug_verification_mode.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/aggregate_state_spilling.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/execution/group_pruning.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/execution/operator/aggregate/group_limit_bound.hpp"
#include "iresearch/execution/operator/aggregate/group_sort_keys.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pairwise_merge.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/weighted_part.hpp"
#include "pdqsort.h"

namespace duckdb {

RadixPartitionedHashTable::RadixPartitionedHashTable(
  GroupingSet& grouping_set_p, const GroupedAggregateData& op_p,
  TupleDataValidityType group_validity_p)
  : GroupingSetTable(grouping_set_p, op_p, group_validity_p) {}

void RadixPartitionedHashTable::AddParams(
  InsertionOrderPreservingMap<std::string>& result) const {
  if (op.group_limit.limit.IsValid()) {
    result["Group Limit"] = absl::StrCat(op.group_limit.limit.GetIndex());
  }
  if (op.minimum_aggregate.IsValid()) {
    std::string aggregate;
    AggregateNameFormatter()(&aggregate,
                             op.aggregates[op.minimum_aggregate.GetIndex()]);
    result["Having"] = absl::StrCat(
      aggregate, " ", ExpressionTypeToOperator(op.minimum_comparison), " ",
      op.minimum_value.ToString());
  }
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
enum class AggregatePartitionState : uint8_t {
  //! Can be finalized
  READY_TO_FINALIZE = 0,
  //! Finalize is in progress
  FINALIZE_IN_PROGRESS = 1,
  //! Finalized, ready to scan
  READY_TO_SCAN = 2,
};

struct AggregatePartition : StateWithBlockableTasks {
  explicit AggregatePartition(std::unique_ptr<TupleDataCollection> data_p)
    : state(AggregatePartitionState::READY_TO_FINALIZE),
      data(std::move(data_p)) {}

  AggregatePartitionState state;
  bool combined_in_place = false;
  bool counted = false;
  bool has_null_group = false;
  std::atomic<bool> finalized{false};

  std::unique_ptr<TupleDataCollection> data;
  ValidityMask alive;
  idx_t group_count = 0;
  idx_t destroyed_chunks = 0;
  idx_t destroyed_rows = 0;
  //! Data of this partition whose aggregate states were exported to spillable
  //! storage
  std::unique_ptr<ColumnDataCollection> exported_data;
  //! When states spill, each partition holds its own arenas, released once the
  //! partition is scanned
  std::shared_ptr<ArenaAllocator> allocator;
  //! Arena holding the imported states (combining may steal from them, so it
  //! must live as long)
  std::shared_ptr<ArenaAllocator> import_allocator;
  //! Combine progress of this partition
  std::atomic<idx_t> combine_chunk_count{0};
  std::atomic<idx_t> combined_chunks{0};

  double GetCombineProgress() const {
    if (finalized.load(std::memory_order_relaxed)) {
      return 1;
    }
    auto chunk_count = combine_chunk_count.load(std::memory_order_relaxed);
    if (chunk_count == 0) {
      return 0;
    }
    auto combined = std::min<idx_t>(
      combined_chunks.load(std::memory_order_relaxed), chunk_count);
    return static_cast<double>(combined) / static_cast<double>(chunk_count);
  }
};

class RadixHTGlobalSinkState;

//! How aggregate state spilling and native row combining are allowed to
//! interleave
enum class SpillPhase {
  //! Rows may still be combined natively, and the exported width may still grow
  //! beyond it
  NATIVE_ALLOWED,
  //! The exported width grew beyond the native width: every combine must export
  //! its rows
  EXPORTED_ONLY,
  //! Rows were combined natively: the exported width can no longer grow beyond
  //! the native width
  NATIVE_COMBINE_STARTED,
};

struct RadixHTConfig {
 public:
  explicit RadixHTConfig(RadixHTGlobalSinkState& sink);

  void Reset();
  void SetRadixBits(const idx_t& radix_bits_p);
  bool SetRadixBitsToExternal();
  void SetPrunedRadixBits(idx_t width, bool skewed);
  idx_t GetRadixBits() const;
  void FreezeRadixBits();
  idx_t GetMaximumSinkRadixBits() const;
  idx_t MaximumSinkRadixBits(idx_t width) const;
  idx_t SinkRadixBitsTarget(idx_t width) const;

 private:
  void SetRadixBitsInternal(idx_t radix_bits_p, bool external);
  idx_t InitialSinkRadixBits() const;
  idx_t ExternalRadixBits(bool dynamic) const;
  idx_t SinkCapacity() const;

 private:
  //! The global sink state
  RadixHTGlobalSinkState& sink;

 public:
  //! Width of tuples
  const idx_t row_width;
  //! Capacity of HTs during the Sink
  idx_t sink_capacity;

 private:
  //! Sink radix bits to initialize with
  static constexpr idx_t MAXIMUM_INITIAL_SINK_RADIX_BITS = 4;
  static constexpr idx_t FROZEN_RADIX_BITS = idx_t(1) << 63;

 public:
  //! Maximum Sink radix bits (independent of threads)
  static constexpr idx_t MAXIMUM_FINAL_SINK_RADIX_BITS = 8;
  static constexpr idx_t MAXIMUM_FINALIZE_SLICE_BITS = 8;

 private:
  //! Current thread-global sink radix bits
  std::atomic<idx_t> sink_radix_bits;
  //! Maximum Sink radix bits (set based on number of threads, if not external)
  idx_t maximum_sink_radix_bits;

 public:
  //! Thresholds at which we reduce the sink radix bits
  //! This needed to reduce cache misses when we have very wide rows
  static constexpr idx_t ROW_WIDTH_THRESHOLD_ONE = 32;
  static constexpr idx_t ROW_WIDTH_THRESHOLD_TWO = 64;

  //! If we have this many or less threads, we grow the HT, otherwise we abandon
  static constexpr idx_t GROW_STRATEGY_THREAD_THRESHOLD = 2;
  //! If we fill this many blocks per partition, we trigger a repartition
  static constexpr double BLOCK_FILL_FACTOR = 0.5;
  //! By how many bits to repartition if a repartition is triggered
  static constexpr idx_t REPARTITION_RADIX_BITS = 2;
  //! Thread-limit divisor for state export and exported partition sizing
  static constexpr idx_t AGGREGATE_STATE_SPILL_DIVISOR = 8;
  //! Arena-only pressure that forces external aggregation
  static constexpr idx_t AGGREGATE_STATE_PRESSURE_DIVISOR = 2;
  //! Estimated memory amplification when importing exported states
  static constexpr idx_t EXPORTED_STATE_MEMORY_MULTIPLIER = 5;
};

struct GroupRank {
  struct Column {
    bool aggregate;
    idx_t index;
  };

  GroupRank(const RadixPartitionedHashTable& radix_ht,
            const GroupLimit& group_limit);

  static std::unique_ptr<GroupRank> TryCreate(
    const RadixPartitionedHashTable& radix_ht);

  idx_t limit;
  std::vector<Column> columns;
  std::vector<column_t> group_columns;
  std::vector<LogicalType> types;
  std::vector<OrderModifiers> order;
  idx_t key_width;
  SortKeyBoundary boundary;
};

static LogicalType GroupRankType(const RadixPartitionedHashTable& radix_ht,
                                 idx_t column) {
  const auto group_count = radix_ht.op.GroupCount();
  return column < group_count
           ? radix_ht.group_types[column]
           : radix_ht.op.aggregate_return_types[column - group_count];
}

GroupRank::GroupRank(const RadixPartitionedHashTable& radix_ht,
                     const GroupLimit& group_limit)
  : limit(group_limit.limit.GetIndex()),
    order(group_limit.order),
    boundary(GroupRankType(radix_ht, group_limit.columns[0]),
             group_limit.order[0], nullptr) {
  const auto group_count = radix_ht.op.GroupCount();
  for (const auto column : group_limit.columns) {
    if (column < group_count) {
      columns.push_back({false, group_columns.size()});
      group_columns.push_back(column);
    } else {
      columns.push_back({true, column - group_count});
    }
    types.push_back(GroupRankType(radix_ht, column));
  }
  key_width = TupleDataLayout::GetSortKeyWidth(types);
}

std::unique_ptr<GroupRank> GroupRank::TryCreate(
  const RadixPartitionedHashTable& radix_ht) {
  auto& group_limit = radix_ht.op.group_limit;
  if (!group_limit.RanksByAggregate(radix_ht.op.GroupCount())) {
    return nullptr;
  }
  D_ASSERT(group_limit.limit.IsValid() && group_limit.limit.GetIndex() != 0);
  return std::make_unique<GroupRank>(radix_ht, group_limit);
}

static std::unique_ptr<GroupPruning> TryCreatePruning(
  const RadixPartitionedHashTable& radix_ht,
  optional_ptr<const GroupRank> rank) {
  const auto& layout = radix_ht.GetLayout();
  const auto& data = radix_ht.op;
  idx_t index;
  idx_t limit = 0;
  auto minimum = std::numeric_limits<int64_t>::min();
  auto strict = false;
  auto nulls_first = false;
  if (rank) {
    if (!rank->columns[0].aggregate) {
      return nullptr;
    }
    index = rank->columns[0].index;
    limit = rank->limit;
    strict = rank->columns.size() == 1;
    nulls_first = rank->order[0].null_type == OrderByNullType::NULLS_FIRST;
  } else if (data.minimum_aggregate.IsValid()) {
    index = data.minimum_aggregate.GetIndex();
    minimum = data.minimum;
  } else {
    return nullptr;
  }
  const auto& aggregates = layout.GetAggregates();
  const auto& aggregate = aggregates[index];
  const auto value =
    PrunedValue::Of(aggregate.function, aggregate.GetFunctionData());
  if (!value || (rank && !value->Ranks(rank->order[0].order_type))) {
    return nullptr;
  }
  optional_idx sign_column;
  auto sign_type = PhysicalType::INVALID;
  if (value->amount == PrunedAmount::SUM) {
    idx_t payload_column = 0;
    for (idx_t i = 0; i < index; i++) {
      payload_column += aggregates[i].child_count;
    }
    sign_type = data.payload_types[payload_column].InternalType();
    if (SignedTypes::Contains(sign_type)) {
      sign_column = payload_column;
    }
  }
  return std::make_unique<GroupPruning>(
    *value, layout.GetOffsets()[layout.ColumnCount() + index], limit, minimum,
    strict, nulls_first, sign_column, sign_type);
}

struct RadixHTSinkData {
  explicit RadixHTSinkData(std::unique_ptr<PartitionedTupleData> data)
    : data(std::move(data)) {}
  ~RadixHTSinkData() {
    if (data) {
      GroupedAggregateHashTable::DestroyStates(*data);
    }
  }

  void Combine(RadixHTSinkData& other) {
    data->Combine(*other.data);
    absl::c_move(other.spare_data, std::back_inserter(spare_data));
    spare_data.push_back(std::move(other.data));
  }

  std::unique_ptr<PartitionedTupleData> data;
  std::vector<std::unique_ptr<PartitionedTupleData>> spare_data;
};

class RadixHTGlobalSinkState : public GlobalSinkState {
 public:
  RadixHTGlobalSinkState(ClientContext& context,
                         const RadixPartitionedHashTable& radix_ht);

  //! Destroys aggregate states (if multi-scan)
  ~RadixHTGlobalSinkState() override;
  void Destroy();

 public:
  idx_t GetThreadLimit() const {
    return temporary_memory_state->GetReservation() / number_of_threads / 10 *
           8;
  }
  idx_t MinimumReservation() const;
  std::unique_ptr<PartitionedTupleData> TakeSpareData(idx_t radix_bits);
  void RecycleData() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  optional_ptr<GroupPruning> Pruning() const {
    return pruning && pruning->Sound() ? pruning.get() : nullptr;
  }

 public:
  ClientContext& context;
  //! Temporary memory state for managing this hash table's memory usage
  std::unique_ptr<TemporaryMemoryState> temporary_memory_state;
  std::atomic<idx_t> minimum_reservation;

  //! Threads that have called Sink
  std::atomic<idx_t> active_threads;
  idx_t number_of_threads;
  //! Memory limit (from BufferManager)
  const idx_t memory_limit;
  //! Block size (from BufferManager)
  const idx_t block_alloc_size;
  //! If any thread has called ht.Abandon() during Sink (meaning uncombined_data
  //! may have duplicates)
  std::atomic<bool> any_abandoned;
  //! Whether we've called Finalize
  bool finalized;
  //! Whether we are doing an external aggregation
  std::atomic<bool> external;

  //! The radix HT
  const RadixPartitionedHashTable& radix_ht;
  //! Config for partitioning
  RadixHTConfig config;

  //! Uncombined partitioned data that will be put into the AggregatePartitions
  std::unique_ptr<PartitionedTupleData> uncombined_data;
  //! The spill metadata of the aggregate layout, set if the states can spill
  std::unique_ptr<AggregateStateSpillPlan> spill_plan;
  bool keep_generations;
  //! Pin properties when scanning
  TupleDataPinProperties scan_pin_properties;
  //! Synchronizes the transition to exported-only aggregation with concurrent
  //! combines
  SpillPhase spill_phase ABSL_GUARDED_BY(lock);
  //! Uncombined exported data, aligned one-to-one with the partitions of
  //! uncombined_data
  std::vector<std::unique_ptr<ColumnDataCollection>> uncombined_exported_data;
  irs::PairwiseMerge<irs::WeightedPart<RadixHTSinkData>> sink_data;
  std::vector<std::unique_ptr<PartitionedTupleData>> spare_data
    ABSL_GUARDED_BY(lock);
  //! Allocators used during the Sink/Finalize
  std::vector<std::shared_ptr<ArenaAllocator>> stored_allocators;
  idx_t stored_allocators_size;

  //! Partitions that are finalized during GetData
  std::vector<std::unique_ptr<AggregatePartition>> partitions;
  //! For keeping track of progress
  std::atomic<idx_t> finalize_done;

  //! Total count before combining
  idx_t count_before_combining;
  std::atomic<idx_t> sink_rows = 0;
  //! Maximum partition size if all unique
  idx_t max_partition_size;

  absl::Mutex admission_lock;
  std::unique_ptr<GroupedAggregateHashTable> admitted
    ABSL_GUARDED_BY(admission_lock);
  std::atomic<const GroupedAggregateHashTable*> full_admitted{nullptr};
  std::unique_ptr<GroupLimitBound> group_bound;
  std::unique_ptr<GroupRank> rank;
  std::unique_ptr<GroupPruning> pruning;
};

RadixHTGlobalSinkState::RadixHTGlobalSinkState(
  ClientContext& context_p, const RadixPartitionedHashTable& radix_ht_p)
  : context(context_p),
    temporary_memory_state(
      TemporaryMemoryManager::Get(context).Register(context)),
    active_threads(0),
    number_of_threads(TaskScheduler::QueryThreads(context)),
    memory_limit(
      BufferManager::GetBufferManager(context).GetOperatorMemoryLimit()),
    block_alloc_size(
      BufferManager::GetBufferManager(context).GetBlockAllocSize()),
    any_abandoned(false),
    finalized(false),
    external(false),
    radix_ht(radix_ht_p),
    config(*this),
    scan_pin_properties(TupleDataPinProperties::DESTROY_AFTER_DONE),
    stored_allocators_size(0),
    finalize_done(0),
    count_before_combining(0),
    max_partition_size(0) {
  spill_plan = AggregateStateSpilling::TryCreateSpillPlan(radix_ht.GetLayout());
  keep_generations = !spill_plan;
  spill_phase = SpillPhase::NATIVE_ALLOWED;
  stored_allocators.reserve(number_of_threads);
  if (radix_ht.grouping_set.size() == radix_ht.op.GroupCount()) {
    group_bound =
      GroupLimitBound::TryCreate(radix_ht.group_types, radix_ht.op.group_limit);
    rank = GroupRank::TryCreate(radix_ht);
    pruning = TryCreatePruning(radix_ht, rank.get());
  }

  minimum_reservation = MinimumReservation();
  temporary_memory_state->SetMinimumReservation(minimum_reservation);
  temporary_memory_state->SetRemainingSizeAndUpdateReservation(
    context, minimum_reservation);
}

idx_t RadixHTGlobalSinkState::MinimumReservation() const {
  auto tuples_per_block = block_alloc_size / radix_ht.GetLayout().GetRowWidth();
  idx_t ht_count =
    LossyNumericCast<idx_t>(static_cast<double>(config.sink_capacity) /
                            GroupedAggregateHashTable::LOAD_FACTOR);
  auto num_partitions =
    RadixPartitioning::NumberOfPartitions(config.GetMaximumSinkRadixBits());
  auto count_per_partition = ht_count / num_partitions;
  auto blocks_per_partition =
    (count_per_partition + tuples_per_block) / tuples_per_block;
  if (!radix_ht.GetLayout().AllConstant()) {
    blocks_per_partition += 1;
  }
  auto ht_size = num_partitions * blocks_per_partition * block_alloc_size +
                 config.sink_capacity * sizeof(ht_entry_t);
  return number_of_threads * ht_size;
}

std::unique_ptr<PartitionedTupleData> RadixHTGlobalSinkState::TakeSpareData(
  idx_t radix_bits) {
  const auto partition_count =
    RadixPartitioning::NumberOfPartitions(radix_bits);
  const absl::MutexLock guard{lock};
  for (idx_t i = spare_data.size(); i > 0; i--) {
    if (spare_data[i - 1]->PartitionCount() != partition_count) {
      continue;
    }
    auto result = std::move(spare_data[i - 1]);
    spare_data.erase(spare_data.begin() + i - 1);
    return result;
  }
  return nullptr;
}

void RadixHTGlobalSinkState::RecycleData() {
  auto recyclable =
    uncombined_data && uncombined_data->PartitionCount() == partitions.size();
  for (idx_t i = 0; recyclable && i < partitions.size(); i++) {
    recyclable = !uncombined_data->GetPartitions()[i] && partitions[i]->data;
  }
  if (recyclable) {
    auto& collections = uncombined_data->GetPartitions();
    for (idx_t i = 0; i < partitions.size(); i++) {
      collections[i] = std::move(partitions[i]->data);
    }
    uncombined_data->Reset();
    spare_data.push_back(std::move(uncombined_data));
  }
  uncombined_data.reset();
  partitions.clear();
}

RadixHTGlobalSinkState::~RadixHTGlobalSinkState() { Destroy(); }

void RadixHTGlobalSinkState::Destroy() {
  const absl::MutexLock guard{lock};
  sink_data.Take();
  if (uncombined_data) {
    GroupedAggregateHashTable::DestroyStates(*uncombined_data);
  }
  for (auto& partition : partitions) {
    auto& data = partition->data;
    if (!data || data->Count() == 0 || !data->GetLayout().HasDestructor()) {
      continue;
    }
    ArenaAllocator allocator(Allocator::DefaultAllocator());
    RowOperationsState row_state(allocator);
    GroupedAggregateHashTable::DestroyStates(
      row_state, *data, partition->destroyed_chunks, partition->destroyed_rows,
      partition->combined_in_place ? &partition->alive : nullptr);
  }
}

RadixHTConfig::RadixHTConfig(RadixHTGlobalSinkState& sink_p)
  : sink(sink_p),
    row_width(sink.radix_ht.GetLayout().GetRowWidth()),
    sink_capacity(SinkCapacity()),
    sink_radix_bits(InitialSinkRadixBits()),
    maximum_sink_radix_bits(MaximumSinkRadixBits(row_width)) {}

void RadixHTConfig::Reset() {
  sink_capacity = SinkCapacity();
  sink_radix_bits = InitialSinkRadixBits();
  maximum_sink_radix_bits = MaximumSinkRadixBits(row_width);
}

void RadixHTConfig::SetRadixBits(const idx_t& radix_bits_p) {
  const auto max_bits =
    std::min(maximum_sink_radix_bits, ExternalRadixBits(true));
  SetRadixBitsInternal(std::min(radix_bits_p, max_bits), false);
}

void RadixHTConfig::SetPrunedRadixBits(const idx_t width, const bool skewed) {
  SetRadixBitsInternal(
    MaximumSinkRadixBits(skewed ? std::max(width, ROW_WIDTH_THRESHOLD_TWO)
                                : width),
    false);
}

bool RadixHTConfig::SetRadixBitsToExternal() {
  SetRadixBitsInternal(ExternalRadixBits(true), true);
  return sink.external;
}

idx_t RadixHTConfig::GetRadixBits() const {
  return sink_radix_bits & ~FROZEN_RADIX_BITS;
}

void RadixHTConfig::FreezeRadixBits() { sink_radix_bits |= FROZEN_RADIX_BITS; }

idx_t RadixHTConfig::GetMaximumSinkRadixBits() const {
  return maximum_sink_radix_bits;
}

void RadixHTConfig::SetRadixBitsInternal(const idx_t radix_bits_p,
                                         bool external) {
  if (sink_radix_bits > radix_bits_p) {
    return;
  }

  const absl::MutexLock guard{sink.lock};
  idx_t old_radix_bits = sink_radix_bits;
  if (old_radix_bits > radix_bits_p ||
      !sink_radix_bits.compare_exchange_strong(old_radix_bits, radix_bits_p)) {
    return;
  }

  if (external) {
    const auto partition_multiplier =
      RadixPartitioning::NumberOfPartitions(radix_bits_p) /
      RadixPartitioning::NumberOfPartitions(old_radix_bits);
    sink.minimum_reservation = sink.minimum_reservation * partition_multiplier;
    sink.external = true;
  }
}

idx_t RadixHTConfig::InitialSinkRadixBits() const {
  return std::min(RadixPartitioning::RadixBitsOfPowerOfTwo(
                    std::bit_ceil(sink.number_of_threads)),
                  MAXIMUM_INITIAL_SINK_RADIX_BITS);
}

idx_t RadixHTConfig::ExternalRadixBits(const bool dynamic) const {
  // Going to many partitions is great for reducing memory usage during the
  // GetData phase However, we can't go to, e.g., 256 partitions when we have 8
  // threads and 200 MiB of memory Because we'll have too many pages in memory
  // to do the partitioning in the first place

  // Assume we can fill half of RAM with pages, and pessimistically assume 4
  // pages per partition
  const auto memory_limit = dynamic
                              ? sink.temporary_memory_state->GetReservation()
                              : sink.memory_limit / 2;
  const auto max_partitions =
    memory_limit / sink.number_of_threads / sink.block_alloc_size / 4;

  // Compute number of bits, rounded down, at least as much as initial bits
  const auto bits = std::max(RadixPartitioning::RadixBits(max_partitions) - 1,
                             InitialSinkRadixBits());

  // Avoid returning 0 or underflowed bits
  if (max_partitions == 0 || bits == 0) {
    return 1;
  }

  // Capped by global maximum
  return std::min(bits, MAXIMUM_FINAL_SINK_RADIX_BITS);
}

idx_t RadixHTConfig::MaximumSinkRadixBits(idx_t width) const {
  if (sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD) {
    return InitialSinkRadixBits();  // Don't repartition unless we go external
  }
  // If rows are very wide we have to reduce the number of partitions, otherwise
  // cache misses get out of hand
  idx_t bits = DConstants::INVALID_INDEX;
  if (width >= ROW_WIDTH_THRESHOLD_TWO) {
    bits = MAXIMUM_FINAL_SINK_RADIX_BITS - 2;
  } else if (width >= ROW_WIDTH_THRESHOLD_ONE) {
    bits = MAXIMUM_FINAL_SINK_RADIX_BITS - 1;
  } else {
    bits = MAXIMUM_FINAL_SINK_RADIX_BITS;
  }
  // Capped by external radix bits
  return std::min(bits, ExternalRadixBits(false));
}

idx_t RadixHTConfig::SinkRadixBitsTarget(const idx_t width) const {
  if (GetRadixBits() == InitialSinkRadixBits()) {
    return MaximumSinkRadixBits(width);
  }
  return MaximumSinkRadixBits(std::max(width, ROW_WIDTH_THRESHOLD_TWO));
}

idx_t RadixHTConfig::SinkCapacity() const {
  if (sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD) {
    // Grow strategy, start off a bit bigger
    return 262144;
  }
  // Start off tiny, we can adapt with DecideAdaptation later
  return 32768;
}

struct GroupAdmission {
  explicit GroupAdmission(const std::vector<LogicalType>& group_types) {
    missing_groups.InitializeEmpty(group_types);
  }

  AggregateHTLookupState lookup_state;
  AggregateHTLookupState full_lookup_state;
  SelectionVector missing{STANDARD_VECTOR_SIZE};
  DataChunk missing_groups;
  Vector addresses{LogicalType::POINTER};
};

struct SinkCounts {
  SinkCounts operator-(const SinkCounts& start) const {
    return {rows - start.rows, keys - start.keys, groups - start.groups};
  }

  idx_t rows = 0;
  idx_t keys = 0;
  idx_t groups = 0;
};

class RadixHTLocalSinkState : public LocalSinkState {
 public:
  RadixHTLocalSinkState(ClientContext& context,
                        const RadixPartitionedHashTable& radix_ht);
  ~RadixHTLocalSinkState() override;
  void ResetForReuse(const RadixPartitionedHashTable& radix_ht,
                     RadixHTGlobalSinkState& gstate);

  SinkCounts Counts() const {
    return {ht->GetSinkCount(), ht->GetLookupCount(),
            ht->GetMaterializedCount() + generation_count};
  }
  void SkipLookups();
  void ResumeLookups();

 public:
  //! Thread-local HT that is re-used after abandoning
  std::unique_ptr<GroupedAggregateHashTable> ht;
  //! Chunk with group columns
  DataChunk group_chunk;

  //! After seeing this many tuples, we decide whether to adapt our strategy
  //! This also serves as the maximum HT sink capacity
  static constexpr idx_t ADAPTIVITY_THRESHOLD = 1048576;
  //! Whether we have decided to adapt our strategy
  bool adapted;
  SinkCounts lookup_start;
  RetryBackoff lookup_backoff;
  //! Whether this local state has already registered itself as active for the
  //! current iteration
  bool registered;
  //! Sink capacity for this thread
  idx_t local_sink_capacity;

  //! Data that is abandoned ends up here (only if we're doing external
  //! aggregation)
  std::unique_ptr<PartitionedTupleData> abandoned_data;
  //! Exported abandoned aggregate states, aligned one-to-one with the
  //! partitions of abandoned_data
  std::vector<std::unique_ptr<ColumnDataCollection>> abandoned_exported_data;
  std::vector<std::unique_ptr<PartitionedTupleData>> generations;
  idx_t generation_count = 0;

  std::unique_ptr<GroupedAggregateHashTable> admitted;
  std::unique_ptr<GroupAdmission> admission;
  SelectionVector admitted_sel{STANDARD_VECTOR_SIZE};
  AdmittedGroups admitted_groups;
  std::unique_ptr<GroupLimitBoundSink> bound;
  bool sampled = false;
};

RadixHTLocalSinkState::RadixHTLocalSinkState(
  ClientContext&, const RadixPartitionedHashTable& radix_ht)
  : adapted(false),
    registered(false),
    local_sink_capacity(DConstants::INVALID_INDEX) {
  // If there are no groups we create a fake group so everything has the same
  // group
  group_chunk.InitializeEmpty(radix_ht.group_types);
  if (radix_ht.grouping_set.empty()) {
    group_chunk.data[0].Reference(Value::TINYINT(42),
                                  count_t(STANDARD_VECTOR_SIZE));
  }
}

RadixHTLocalSinkState::~RadixHTLocalSinkState() {
  if (abandoned_data) {
    GroupedAggregateHashTable::DestroyStates(*abandoned_data);
  }
  for (auto& generation : generations) {
    GroupedAggregateHashTable::DestroyStates(*generation);
  }
}

void RadixHTLocalSinkState::ResetForReuse(
  const RadixPartitionedHashTable& radix_ht, RadixHTGlobalSinkState& gstate) {
  group_chunk.Reset();
  if (radix_ht.grouping_set.empty()) {
    group_chunk.data[0].Reference(Value::TINYINT(42),
                                  count_t(STANDARD_VECTOR_SIZE));
  }
  registered = false;
  lookup_start = SinkCounts();
  lookup_backoff = RetryBackoff();
  abandoned_data.reset();
  abandoned_exported_data.clear();
  generations.clear();
  generation_count = 0;
  admitted.reset();
  admission.reset();
  bound.reset();
  sampled = false;
  if (!ht) {
    adapted = false;
    local_sink_capacity = DConstants::INVALID_INDEX;
    return;
  }

  local_sink_capacity = std::max(gstate.config.sink_capacity, ht->Capacity());
  const auto radix_bits = gstate.config.GetRadixBits();
  ht->ResetForNewIteration(radix_bits, gstate.TakeSpareData(radix_bits));
  if (gstate.number_of_threads >
      RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
    ht->EnableHLL(true);
    adapted = false;
  } else {
    adapted = true;
  }
}

void RadixHTLocalSinkState::SkipLookups() {
  ht->SkipLookups(true);
  lookup_backoff.Record(false);
  adapted = true;
}

void RadixHTLocalSinkState::ResumeLookups() {
  ht->SkipLookups(false);
  ht->EnableHLL(true);
  lookup_start = Counts();
  adapted = false;
}

std::unique_ptr<GlobalSinkState> RadixPartitionedHashTable::GetGlobalSinkState(
  ClientContext& context) const {
  if (op.group_limit.filter) {
    op.group_limit.filter->Reset();
  }
  return std::make_unique<RadixHTGlobalSinkState>(context, *this);
}

std::unique_ptr<LocalSinkState> RadixPartitionedHashTable::GetLocalSinkState(
  ExecutionContext& context) const {
  return std::make_unique<RadixHTLocalSinkState>(context.client, *this);
}

void RadixPartitionedHashTable::ResetGlobalSinkState(ClientContext& context,
                                                     GlobalSinkState& gstate_p,
                                                     idx_t thread_count) const {
  D_ASSERT(thread_count > 0);
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  gstate.Destroy();
  gstate.number_of_threads = thread_count;
  gstate.config.Reset();
  gstate.minimum_reservation = gstate.MinimumReservation();
  gstate.temporary_memory_state->SetMinimumReservation(
    gstate.minimum_reservation);
  gstate.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
    context, gstate.minimum_reservation);
  gstate.finalized = false;
  gstate.external = false;
  gstate.active_threads = 0;
  gstate.any_abandoned = false;
  gstate.uncombined_exported_data.clear();
  {
    const absl::MutexLock guard{gstate.lock};
    gstate.spill_phase = SpillPhase::NATIVE_ALLOWED;
    gstate.RecycleData();
  }
  gstate.stored_allocators.clear();
  gstate.stored_allocators_size = 0;
  gstate.finalize_done = 0;
  gstate.scan_pin_properties = TupleDataPinProperties::DESTROY_AFTER_DONE;
  gstate.count_before_combining = 0;
  gstate.sink_rows = 0;
  gstate.max_partition_size = 0;
  {
    const absl::MutexLock guard{gstate.admission_lock};
    gstate.admitted.reset();
  }
  gstate.full_admitted = nullptr;
  if (gstate.group_bound) {
    gstate.group_bound->Reset();
  }
  if (gstate.rank) {
    gstate.rank->boundary.Reset();
  }
  if (gstate.pruning) {
    gstate.pruning->Reset();
  }
}

void RadixPartitionedHashTable::ResetLocalSinkState(
  ExecutionContext& context, GlobalSinkState& gstate_p,
  LocalSinkState& lstate_p) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  auto& lstate = downCast<RadixHTLocalSinkState>(lstate_p);
  lstate.ResetForReuse(*this, gstate);
}

idx_t AdmitGroups(ClientContext& context,
                  const RadixPartitionedHashTable& radix_ht,
                  RadixHTGlobalSinkState& gstate, RadixHTLocalSinkState& lstate,
                  DataChunk& groups) {
  if (!lstate.admission) {
    lstate.admission = std::make_unique<GroupAdmission>(radix_ht.group_types);
  }
  auto& admission = *lstate.admission;
  if (const auto full = gstate.full_admitted.load(std::memory_order_acquire)) {
    return full->LookupGroups(groups, admission.full_lookup_state,
                              lstate.admitted_sel);
  }
  auto& allocator = BufferAllocator::Get(context);
  if (!lstate.admitted) {
    lstate.admitted = std::make_unique<GroupedAggregateHashTable>(
      context, allocator, radix_ht.group_types, radix_ht.group_validity);
  }
  auto& local = *lstate.admitted;
  const auto found =
    local.LookupGroups(groups, admission.lookup_state, lstate.admitted_sel);
  if (found == groups.size()) {
    return found;
  }
  validity_t missing_rows[ValidityMask::STANDARD_ENTRY_COUNT];
  ValidityMask is_missing(missing_rows, STANDARD_VECTOR_SIZE);
  is_missing.SetAllValid(groups.size());
  for (idx_t i = 0; i < found; i++) {
    is_missing.SetInvalidUnsafe(lstate.admitted_sel.get_index(i));
  }
  const auto missing_count =
    admission.missing.SelectMask(missing_rows, groups.size());
  auto& candidates = admission.missing_groups;
  candidates.Slice(groups, admission.missing, missing_count);
  const auto limit = radix_ht.op.group_limit.limit.GetIndex();
  {
    const absl::MutexLock guard{gstate.admission_lock};
    if (!gstate.admitted) {
      gstate.admitted = std::make_unique<GroupedAggregateHashTable>(
        context, allocator, radix_ht.group_types, radix_ht.group_validity);
    }
    auto& global = *gstate.admitted;
    if (global.Count() + missing_count <= limit) {
      global.FindOrCreateGroups(candidates, admission.addresses);
    } else {
      DataChunk candidate;
      candidate.InitializeEmpty(radix_ht.group_types);
      for (idx_t i = 0; i < missing_count && global.Count() < limit; i++) {
        candidate.Slice(groups,
                        SelectionVector(admission.missing.data() + i, 1), 1);
        global.FindOrCreateGroups(candidate, admission.addresses);
      }
    }
    if (global.Count() >= limit) {
      gstate.full_admitted.store(&global, std::memory_order_release);
      return global.LookupGroups(groups, admission.full_lookup_state,
                                 lstate.admitted_sel);
    }
  }
  local.FindOrCreateGroups(candidates, admission.addresses);
  return groups.size();
}

static bool MostlyUnique(const RadixHTGlobalSinkState& gstate,
                         const idx_t unique_count, const idx_t keys) {
  //! If the number of unique values is greater than this percentage, we skip
  //! lookups altogether
  static constexpr double SKIP_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD = 0.95;
  static constexpr double SKIP_PRUNED_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD = 0.75;
  return static_cast<double>(unique_count) / static_cast<double>(keys) >
         (gstate.pruning ? SKIP_PRUNED_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD
                         : SKIP_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD);
}

static void AdaptLookups(const RadixHTGlobalSinkState& gstate,
                         RadixHTLocalSinkState& lstate) {
  auto& ht = *lstate.ht;
  if (gstate.external) {
    ht.EnableHLL(false);
    return;
  }
  if (!ht.SkipsLookups()) {
    if (lstate.adapted) {
      return;
    }
    const auto counts = lstate.Counts() - lstate.lookup_start;
    if (!MostlyUnique(gstate, std::min(ht.GetHLLUpperBound(), counts.groups),
                      counts.keys)) {
      lstate.lookup_backoff.Record(true);
      return;
    }
    lstate.SkipLookups();
  } else if (ht.HLLEnabled()) {
    const auto keys = ht.Count();
    if (!MostlyUnique(
          gstate, std::midpoint(std::min(ht.GetHLLUpperBound(), keys), keys),
          keys)) {
      lstate.ResumeLookups();
      return;
    }
    lstate.lookup_backoff.Record(false);
  }
  ht.EnableHLL(!lstate.lookup_backoff.Skips());
}

void DecideAdaptation(RadixHTGlobalSinkState& gstate,
                      RadixHTLocalSinkState& lstate) {
  //! If the deduplication rate could be increased by this number, we increase
  //! our sink capacity
  static constexpr double CAPACITY_INCREASE_DEDUPLICATION_RATE_THRESHOLD = 2.0;

  if (gstate.external) {
    return;  // Shouldn't adapt after this flag has been set
  }

  auto& ht = *lstate.ht;
  const auto counts = lstate.Counts() - lstate.lookup_start;
  D_ASSERT(counts.rows >= RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD);

  // Estimated unique count (unaffected by HT size)
  const auto hll_count = std::min(ht.GetHLLUpperBound(), counts.groups);

  // Compute actual deduplicated percentage and potential deduplicated count
  // (estimated by hll)
  const auto deduplicated_percentage =
    static_cast<double>(counts.groups) / static_cast<double>(counts.rows);
  const auto hll_percentage =
    static_cast<double>(hll_count) / static_cast<double>(counts.rows);
  if (MostlyUnique(gstate, hll_count, counts.keys)) {
    // Almost everything is unique, skip lookups, just append, defer
    // deduplication to GetData phase
    gstate.any_abandoned = true;
    ht.Abandon();
    lstate.SkipLookups();
    return;
  }

  const auto potential_increase_rate = deduplicated_percentage / hll_percentage;
  if (potential_increase_rate >
      CAPACITY_INCREASE_DEDUPLICATION_RATE_THRESHOLD) {
    // We could be deduplicating a lot better, increase HT capacity
    D_ASSERT(std::has_single_bit(RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD));
    const auto new_capacity =
      std::min(GroupedAggregateHashTable::GetCapacityForCount(hll_count),
               RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD);
    lstate.local_sink_capacity =
      std::max(gstate.config.sink_capacity, new_capacity);
    gstate.any_abandoned = true;
    ht.Abandon();
    ht.Resize(lstate.local_sink_capacity);
  }
}

// Grow abandoned_data (frozen at the radix bits of when we first went external)
// up to the current radix bits, so it never has fewer partitions than the data
// merged into it - Repartition/Combine only handle new >= old.
void GrowAbandonedDataToRadixBits(ClientContext& context,
                                  RadixHTGlobalSinkState& gstate,
                                  RadixHTLocalSinkState& lstate,
                                  const idx_t radix_bits) {
  if (!lstate.abandoned_data ||
      lstate.abandoned_data->PartitionCount() >=
        RadixPartitioning::NumberOfPartitions(radix_bits)) {
    return;
  }
  auto new_abandoned_data = std::make_unique<PartitionedTupleData>(
    BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(),
    MemoryTag::HASH_TABLE, radix_bits,
    gstate.radix_ht.GetLayout().ColumnCount() - 1, context);
  absl::Cleanup destroy = [&] {
    GroupedAggregateHashTable::DestroyStates(*new_abandoned_data);
  };
  lstate.abandoned_data->Repartition(context, *new_abandoned_data);
  std::move(destroy).Cancel();
  lstate.abandoned_data = std::move(new_abandoned_data);
}

static void AbandonHTData(ClientContext& context, GroupedAggregateHashTable& ht,
                          PartitionedTupleData& abandoned_data) {
  auto data = ht.AcquirePartitionedData();
  absl::Cleanup destroy = [&] {
    GroupedAggregateHashTable::DestroyStates(*data);
  };
  data->Repartition(context, abandoned_data);
  std::move(destroy).Cancel();
}

// Grow a set of exported collections to a larger partition count by splitting
// each collection sequentially, so that only one source and its split targets
// are ever appended to at a time
void GrowExportedData(
  ClientContext& context, RadixHTGlobalSinkState& gstate,
  std::vector<std::unique_ptr<ColumnDataCollection>>& exported,
  idx_t new_partition_count) {
  const auto old_partition_count = exported.size();
  D_ASSERT(new_partition_count > old_partition_count);
  D_ASSERT(new_partition_count % old_partition_count == 0);
  const auto fan_out = new_partition_count / old_partition_count;
  const auto radix_bits =
    RadixPartitioning::RadixBitsOfPowerOfTwo(new_partition_count);
  const auto hash_col_idx = gstate.radix_ht.GetLayout().ColumnCount() - 1;

  std::vector<std::unique_ptr<ColumnDataCollection>> grown(new_partition_count);
  DataChunk chunk;
  DataChunk target_chunk;
  for (idx_t old_idx = 0; old_idx < old_partition_count; old_idx++) {
    if (!exported[old_idx] || exported[old_idx]->Count() == 0) {
      continue;
    }
    auto& source = *exported[old_idx];
    if (chunk.data.empty()) {
      chunk.Initialize(Allocator::Get(context), source.Types());
      target_chunk.Initialize(Allocator::Get(context), source.Types());
    }
    ColumnDataScanState scan_state;
    source.InitializeScan(scan_state,
                          ColumnDataScanProperties::DISALLOW_ZERO_COPY);
    SelectionVector sel(STANDARD_VECTOR_SIZE);
    while (source.Scan(scan_state, chunk)) {
      const auto count = chunk.size();
      const auto hashes = FlatVector::GetData<hash_t>(chunk.data[hash_col_idx]);
      for (idx_t target = 0; target < fan_out; target++) {
        const idx_t target_idx = old_idx * fan_out + target;
        idx_t sel_count = 0;
        for (idx_t i = 0; i < count; i++) {
          if (RadixPartitioning::ApplyMask(hashes[i], radix_bits) ==
              target_idx) {
            sel.set_index(sel_count++, i);
          }
        }
        if (sel_count == 0) {
          continue;
        }
        if (!grown[target_idx]) {
          grown[target_idx] = std::make_unique<ColumnDataCollection>(
            BufferManager::GetBufferManager(context), source.Types());
        }
        target_chunk.Reset();
        target_chunk.Slice(chunk, sel, sel_count);
        grown[target_idx]->Append(target_chunk);
      }
    }
    exported[old_idx].reset();
  }
  exported = std::move(grown);
}

// Export the abandoned states to spillable storage, so that their arena can be
// freed. Every abandoned partition is exported sequentially into its own column
// collection, so only one collection is being appended to at any time.
void ExportAbandonedData(ClientContext& context, RadixHTGlobalSinkState& gstate,
                         RadixHTLocalSinkState& lstate) {
  if (!lstate.abandoned_data || lstate.abandoned_data->Count() == 0) {
    return;
  }
  const auto partition_count = lstate.abandoned_data->PartitionCount();
  const auto radix_bits =
    RadixPartitioning::RadixBitsOfPowerOfTwo(partition_count);
  const auto hash_col_idx = gstate.radix_ht.GetLayout().ColumnCount() - 1;
  if (!lstate.abandoned_exported_data.empty() &&
      lstate.abandoned_exported_data.size() < partition_count) {
    // The abandoned data has grown to more radix bits since we last exported,
    // grow to match
    GrowExportedData(context, gstate, lstate.abandoned_exported_data,
                     partition_count);
  }
  if (lstate.abandoned_exported_data.size() < partition_count) {
    lstate.abandoned_exported_data.resize(partition_count);
  }
  auto exported_radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(
    lstate.abandoned_exported_data.size());
  ArenaAllocator scratch_allocator(Allocator::Get(context));
  auto& partitions = lstate.abandoned_data->GetPartitions();
  for (idx_t partition_idx = 0; partition_idx < partition_count;
       partition_idx++) {
    auto& partition = *partitions[partition_idx];
    if (partition.Count() == 0) {
      continue;
    }
    AggregateStateSpilling::ExportStates(
      context, gstate.radix_ht.GetLayout(), *gstate.spill_plan, partition,
      lstate.abandoned_exported_data, exported_radix_bits, scratch_allocator);
  }
  // The finalize phase imports and combines one exported partition at a time,
  // so their size must stay well below the memory limit: grow the exported
  // partitions when they get too big
  idx_t exported_bytes = 0;
  for (auto& exported : lstate.abandoned_exported_data) {
    exported_bytes += exported ? exported->SizeInBytes() : 0;
  }
  while (exported_bytes / lstate.abandoned_exported_data.size() >
           gstate.GetThreadLimit() /
             RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR &&
         exported_radix_bits + RadixHTConfig::REPARTITION_RADIX_BITS <=
           RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS) {
    {
      // Widening beyond the native width forces every subsequent combine to
      // export its rows. Once rows were combined natively, the exported width
      // must stay instead.
      const absl::MutexLock guard{gstate.lock};
      if (gstate.spill_phase == SpillPhase::NATIVE_COMBINE_STARTED) {
        break;
      }
      gstate.spill_phase = SpillPhase::EXPORTED_ONLY;
    }
    exported_radix_bits += RadixHTConfig::REPARTITION_RADIX_BITS;
    GrowExportedData(
      context, gstate, lstate.abandoned_exported_data,
      RadixPartitioning::NumberOfPartitions(exported_radix_bits));
  }
  // The source rows were destroyed as they were exported, start over with an
  // empty collection
  lstate.abandoned_data = std::make_unique<PartitionedTupleData>(
    BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(),
    MemoryTag::HASH_TABLE, radix_bits, hash_col_idx, context);
}

// Whether the aggregate arena alone approaches the thread memory limit
bool StatePressureExceeded(RadixHTGlobalSinkState& gstate,
                           GroupedAggregateHashTable& ht) {
  return ht.GetAggregateAllocator()->AllocationSize() >
         gstate.GetThreadLimit() /
           RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR;
}

// Whether this thread's aggregate states should be exported to spillable
// storage
bool ShouldExportStates(RadixHTGlobalSinkState& gstate,
                        RadixHTLocalSinkState& lstate,
                        GroupedAggregateHashTable& ht) {
  const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
  if (arena_size == 0) {
    // every current state is inline, and exporting would only cost
    return false;
  }
  if (StatePressureExceeded(gstate, ht) ||
      !lstate.abandoned_exported_data.empty()) {
    return true;
  }
  if (!gstate.external) {
    return false;
  }
  return arena_size >=
         gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

void GrowReservation(ClientContext& context, RadixHTGlobalSinkState& gstate,
                     const idx_t aggregate_allocator_size,
                     const idx_t thread_size)
  ABSL_EXCLUSIVE_LOCKS_REQUIRED(gstate.lock) {
  auto& temporary_memory_state = *gstate.temporary_memory_state;
  temporary_memory_state.SetMinimumReservation(aggregate_allocator_size *
                                                 gstate.number_of_threads +
                                               gstate.minimum_reservation);
  const auto remaining_size =
    std::max<idx_t>(2 * gstate.number_of_threads * thread_size,
                    temporary_memory_state.GetRemainingSize());
  temporary_memory_state.SetRemainingSizeAndUpdateReservation(context,
                                                              remaining_size);
}

static void FoldGenerations(ClientContext& context,
                            RadixHTLocalSinkState& lstate,
                            PartitionedTupleData& target) {
  for (auto& generation : lstate.generations) {
    generation->Repartition(context, target);
  }
  lstate.generations.clear();
  lstate.generation_count = 0;
}

void MaybeRepartition(ClientContext& context, RadixHTGlobalSinkState& gstate,
                      RadixHTLocalSinkState& lstate, const bool combine) {
  auto& config = gstate.config;
  auto& ht = *lstate.ht;

  // Check if we're approaching the memory limit
  idx_t generation_size = 0;
  for (auto& generation : lstate.generations) {
    generation_size += generation->SizeInBytes();
  }
  const auto aggregate_allocator_size =
    ht.GetAggregateAllocator()->AllocationSize();
  const auto total_size =
    aggregate_allocator_size + ht.GetPartitionedData().SizeInBytes() +
    generation_size +
    ht.CapacityForChunk(combine ? 0 : STANDARD_VECTOR_SIZE) *
      sizeof(ht_entry_t);
  if (total_size > gstate.GetThreadLimit()) {
    // We're over the thread memory limit
    if (!gstate.external) {
      // We haven't yet triggered out-of-core behavior, but maybe we don't have
      // to, grab the lock and check again
      const absl::MutexLock guard{gstate.lock};
      if (total_size > gstate.GetThreadLimit()) {
        // Out-of-core would be triggered below, update minimum reservation and
        // try to increase the reservation
        GrowReservation(context, gstate, aggregate_allocator_size, total_size);
      }
    }
  }

  if (total_size > gstate.GetThreadLimit()) {
    if (gstate.config.SetRadixBitsToExternal()) {
      // We're approaching the memory limit, unpin the data
      const auto external_radix_bits = config.GetRadixBits();
      if (!lstate.abandoned_data) {
        lstate.abandoned_data = std::make_unique<PartitionedTupleData>(
          BufferManager::GetBufferManager(context),
          gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE,
          external_radix_bits, gstate.radix_ht.GetLayout().ColumnCount() - 1,
          context);
      } else {
        GrowAbandonedDataToRadixBits(context, gstate, lstate,
                                     external_radix_bits);
      }
      ht.SetRadixBits(external_radix_bits);
      AbandonHTData(context, ht, *lstate.abandoned_data);
      FoldGenerations(context, lstate, *lstate.abandoned_data);
    }
  }

  // We can go external when there are few threads, but we shouldn't repartition
  // here
  if (!combine && gstate.number_of_threads <=
                    RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
    return;
  }

  const auto partition_count = ht.GetPartitionedData().PartitionCount();
  const auto current_radix_bits =
    RadixPartitioning::RadixBitsOfPowerOfTwo(partition_count);
  D_ASSERT(current_radix_bits <= config.GetRadixBits());

  const auto row_size_per_partition =
    (ht.GetMaterializedCount() + lstate.generation_count) *
    ht.GetPartitionedData().GetLayout().GetRowWidth() / partition_count;
  if (row_size_per_partition >
      LossyNumericCast<idx_t>(config.BLOCK_FILL_FACTOR *
                              static_cast<double>(gstate.block_alloc_size))) {
    // We crossed our block filling threshold, try to increment radix bits
    const auto bytes_per_row =
      (ht.GetPartitionedData().SizeInBytes() + generation_size) /
      (ht.GetMaterializedCount() + lstate.generation_count);
    if (const auto pruning = gstate.Pruning()) {
      const auto rows = ht.GetMaterializedCount() + lstate.generation_count;
      const auto mean = pruning->MeanAmount(ht.GetSinkCount(), rows);
      config.SetPrunedRadixBits(bytes_per_row, double(pruning->Floor()) > mean);
    } else {
      config.SetRadixBits(config.SinkRadixBitsTarget(bytes_per_row));
    }
  }

  const auto global_radix_bits = config.GetRadixBits();
  if (current_radix_bits == global_radix_bits) {
    return;  // We're already on the right number of radix bits
  }

  // We're out-of-sync with the global radix bits, repartition
  ht.SetRadixBits(global_radix_bits);
  if (gstate.keep_generations && !gstate.external) {
    lstate.generation_count += ht.GetMaterializedCount();
    lstate.generations.push_back(ht.AcquirePartitionedData());
  } else {
    ht.Repartition();
  }
}

void RadixPartitionedHashTable::Sink(ExecutionContext& context,
                                     DataChunk& chunk, OperatorSinkInput& input,
                                     DataChunk& payload_input,
                                     const std::vector<idx_t>& filter) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(input.global_state);
  auto& lstate = downCast<RadixHTLocalSinkState>(input.local_state);
  if (!lstate.ht) {
    lstate.local_sink_capacity = gstate.config.sink_capacity;
    lstate.ht = CreateHT(context.client, lstate.local_sink_capacity,
                         gstate.config.GetRadixBits());
    if (gstate.number_of_threads >
        RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
      // Not using grow strategy, so we enable the HLL to potentially adapt
      // later
      lstate.ht->EnableHLL(true);
    } else {
      // Using grow strategy, so won't ever adapt
      lstate.adapted = true;
    }
  }
  if (!lstate.registered) {
    gstate.active_threads++;
    lstate.registered = true;
  }

  auto& group_chunk = lstate.group_chunk;
  PopulateGroupChunk(group_chunk, chunk);
  if (gstate.pruning) {
    gstate.pruning->CheckSigns(payload_input);
  }

  auto& ht = *lstate.ht;
  if (op.group_limit.limit.IsValid() &&
      (gstate.group_bound || op.group_limit.columns.empty())) {
    idx_t admitted;
    optional_ptr<GroupLimitBoundSink> bound;
    if (gstate.group_bound) {
      if (!lstate.bound) {
        lstate.bound = std::make_unique<GroupLimitBoundSink>(
          BufferAllocator::Get(context.client), *gstate.group_bound);
      }
      bound = lstate.bound.get();
      admitted =
        bound->Admit(*gstate.group_bound, group_chunk, lstate.admitted_sel);
    } else {
      admitted =
        AdmitGroups(context.client, *this, gstate, lstate, group_chunk);
    }
    if (admitted == 0) {
      return;
    }
    const auto new_groups = lstate.admitted_groups.Add(
      ht, group_chunk, payload_input, filter, lstate.admitted_sel, admitted);
    if (bound && new_groups != 0) {
      bound->AddNewGroups(*gstate.group_bound, ht, new_groups,
                          group_chunk.GetTypes(), gstate.any_abandoned);
    }
  } else {
    ht.AddChunk(group_chunk, payload_input, filter);
  }

  // Decide whether we should adapt our strategy to the data
  if (!lstate.adapted && ht.GetSinkCount() - lstate.lookup_start.rows >=
                           RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD) {
    DecideAdaptation(gstate, lstate);
    ht.EnableHLL(false);  // Can be disabled now (costs 5-10% performance in
                          // worst case, single column distinct)
    lstate.adapted = true;
  }

  if (gstate.spill_plan && !gstate.external &&
      StatePressureExceeded(gstate, ht)) {
    const absl::MutexLock guard{gstate.lock};
    if (StatePressureExceeded(gstate, ht)) {
      const auto aggregate_allocator_size =
        ht.GetAggregateAllocator()->AllocationSize();
      GrowReservation(context.client, gstate, aggregate_allocator_size,
                      RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR *
                        aggregate_allocator_size);
    }
  }

  if (ht.Count() + STANDARD_VECTOR_SIZE <
        GroupedAggregateHashTable::ResizeThreshold(
          lstate.local_sink_capacity) &&
      !(gstate.spill_plan && StatePressureExceeded(gstate, ht))) {
    // We can fit another chunk, and the aggregate states are not under memory
    // pressure either. The state check matters for few groups with large
    // states: those never fill the hash table, but their arena must still be
    // flushed and exported before it exhausts the limit.
    return;
  }

  if (gstate.number_of_threads >
        RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD ||
      gstate.external) {
    if (auto pruning = gstate.Pruning();
        pruning && pruning->Samples() && !lstate.sampled) {
      pruning->Sample(ht);
      lstate.sampled = true;
    }
    AdaptLookups(gstate, lstate);
    // 'Reset' the HT without taking its data, we can just keep appending to the
    // same collection This only works because we never resize the HT We don't
    // do this when running with 1 or 2 threads, it only makes sense when
    // there's many threads
    gstate.any_abandoned = true;
    ht.Abandon();
  }

  // Check if we need to repartition
  const auto radix_bits_before = ht.GetRadixBits();
  MaybeRepartition(context.client, gstate, lstate, false);
  const auto repartitioned = radix_bits_before != ht.GetRadixBits();

  if (repartitioned && ht.Count() != 0) {
    // We repartitioned, but we didn't clear the pointer table / reset the count
    // because we're on 1 or 2 threads
    gstate.any_abandoned = true;
    ht.Abandon();
    if (gstate.external) {
      ht.Resize(lstate.local_sink_capacity);
    }
  }

  if (gstate.spill_plan && ShouldExportStates(gstate, lstate, ht)) {
    // Move everything the HT has abandoned out of it, export the states, and
    // free the arena, so that the state payloads can spill with the rest of the
    // data
    if (!gstate.external) {
      // State pressure also makes the sink external: the finalize phase
      // processes one partition at a time, so the partitions must shrink to fit
      // their states in memory
      gstate.config.SetRadixBitsToExternal();
      ht.SetRadixBits(gstate.config.GetRadixBits());
    }
    gstate.any_abandoned = true;
    ht.Abandon();
    if (!lstate.abandoned_data) {
      lstate.abandoned_data = std::make_unique<PartitionedTupleData>(
        BufferManager::GetBufferManager(context.client),
        gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE,
        ht.GetRadixBits(), gstate.radix_ht.GetLayout().ColumnCount() - 1,
        context.client);
    } else {
      GrowAbandonedDataToRadixBits(context.client, gstate, lstate,
                                   ht.GetRadixBits());
    }
    AbandonHTData(context.client, ht, *lstate.abandoned_data);
    ExportAbandonedData(context.client, gstate, lstate);
    ht.GetAggregateAllocator()->Destroy();
  }

  // TODO: combine early and often
}

void RadixPartitionedHashTable::Combine(ExecutionContext& context,
                                        GlobalSinkState& gstate_p,
                                        LocalSinkState& lstate_p) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  auto& lstate = downCast<RadixHTLocalSinkState>(lstate_p);
  if (!lstate.ht) {
    return;
  }
  if (auto pruning = gstate.Pruning(); pruning && pruning->Samples()) {
    pruning->Sample(*lstate.ht);
  }

  gstate.config.FreezeRadixBits();
  MaybeRepartition(context.client, gstate, lstate, true);

  auto& ht = *lstate.ht;
  DUCKDB_LOG(context.client, PhysicalOperatorLogType,
             *context.pipeline->GetSink(), "RadixPartitionedHashTable",
             "Combine",
             {{"rows", absl::StrCat(ht.GetSinkCount())},
              {"lookups", absl::StrCat(ht.GetLookupCount())}});
  auto lstate_data = ht.TakePartitionedData();
  absl::Cleanup destroy = [&] {
    if (lstate_data) {
      GroupedAggregateHashTable::DestroyStates(*lstate_data);
    }
  };
  if (lstate.abandoned_data) {
    // Data is abandoned when the sink goes external, and also when aggregate
    // state pressure forces the states to be exported without the sink being
    // external
    D_ASSERT(gstate.external || gstate.spill_plan);
    // The global radix bits may have grown after we last sized abandoned_data -
    // grow it to match before combining
    GrowAbandonedDataToRadixBits(context.client, gstate, lstate,
                                 gstate.config.GetRadixBits());
    D_ASSERT(lstate.abandoned_data->PartitionCount() ==
             lstate_data->PartitionCount());
    D_ASSERT(
      lstate.abandoned_data->PartitionCount() ==
      RadixPartitioning::NumberOfPartitions(gstate.config.GetRadixBits()));
    FoldGenerations(context.client, lstate, *lstate.abandoned_data);
    lstate.abandoned_data->Combine(*lstate_data);
  } else {
    FoldGenerations(context.client, lstate, *lstate_data);
    lstate.abandoned_data = std::move(lstate_data);
  }
  std::move(destroy).Cancel();

  bool must_export = false;
  if (gstate.spill_plan) {
    // The decision between combining rows natively and exporting them must be
    // synchronized with the exported width: after it grew beyond the native
    // width, every combine must export, and conversely a native combine pins
    // the exported width for good
    const absl::MutexLock guard{gstate.lock};
    if (gstate.spill_phase == SpillPhase::EXPORTED_ONLY) {
      must_export = true;
    } else {
      gstate.spill_phase = SpillPhase::NATIVE_COMBINE_STARTED;
    }
  }
  if (gstate.spill_plan &&
      (must_export || ShouldExportStates(gstate, lstate, ht))) {
    // Everything this thread produced is in abandoned_data now, export it and
    // free the arena
    ExportAbandonedData(context.client, gstate, lstate);
    ht.GetAggregateAllocator()->Destroy();
  }

  D_ASSERT(!gstate.finalized);
  if (gstate.pruning) {
    gstate.sink_rows += ht.GetSinkCount();
  }
  auto aggregate_allocator = ht.GetAggregateAllocator();
  if (aggregate_allocator->AllocationSize() != 0) {
    const absl::MutexLock guard{gstate.lock};
    gstate.stored_allocators.emplace_back(std::move(aggregate_allocator));
    gstate.stored_allocators_size +=
      gstate.stored_allocators.back()->AllocationSize();
  }
  gstate.sink_data.Add(
    {std::make_unique<RadixHTSinkData>(std::move(lstate.abandoned_data))},
    irs::WeightedPart<RadixHTSinkData>::Merge);
  if (!lstate.abandoned_exported_data.empty()) {
    const absl::MutexLock guard{gstate.lock};
    if (gstate.uncombined_exported_data.empty()) {
      gstate.uncombined_exported_data =
        std::move(lstate.abandoned_exported_data);
    } else {
      if (gstate.uncombined_exported_data.size() <
          lstate.abandoned_exported_data.size()) {
        GrowExportedData(context.client, gstate,
                         gstate.uncombined_exported_data,
                         lstate.abandoned_exported_data.size());
      } else if (lstate.abandoned_exported_data.size() <
                 gstate.uncombined_exported_data.size()) {
        GrowExportedData(context.client, gstate, lstate.abandoned_exported_data,
                         gstate.uncombined_exported_data.size());
      }
      for (idx_t i = 0; i < gstate.uncombined_exported_data.size(); i++) {
        if (!lstate.abandoned_exported_data[i]) {
          continue;
        }
        if (gstate.uncombined_exported_data[i]) {
          gstate.uncombined_exported_data[i]->Combine(
            *lstate.abandoned_exported_data[i]);
        } else {
          gstate.uncombined_exported_data[i] =
            std::move(lstate.abandoned_exported_data[i]);
        }
      }
      lstate.abandoned_exported_data.clear();
    }
  }
}

void RadixPartitionedHashTable::Finalize(ClientContext& context,
                                         GlobalSinkState& gstate_p) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  const absl::MutexLock guard{gstate.lock};
  D_ASSERT(!gstate.finalized);

  if (const auto sink_data = gstate.sink_data.Take().value) {
    gstate.uncombined_data = std::move(sink_data->data);
    absl::c_move(sink_data->spare_data, std::back_inserter(gstate.spare_data));
  }

  if (!gstate.uncombined_exported_data.empty() &&
      (!gstate.uncombined_data || gstate.uncombined_exported_data.size() !=
                                    gstate.uncombined_data->PartitionCount())) {
    // The exported side grew to more partitions than the native side, which
    // only happens when state pressure made every thread drain: all rows travel
    // in the exported form
    D_ASSERT(gstate.spill_phase == SpillPhase::EXPORTED_ONLY);
    D_ASSERT(!gstate.uncombined_data || gstate.uncombined_data->Count() == 0);
    gstate.count_before_combining = 0;
    const auto n_partitions = gstate.uncombined_exported_data.size();
    gstate.partitions.reserve(n_partitions);
    for (idx_t i = 0; i < n_partitions; i++) {
      auto empty_data = std::make_unique<TupleDataCollection>(
        BufferManager::GetBufferManager(context),
        gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE, nullptr,
        context);
      gstate.partitions.emplace_back(
        std::make_unique<AggregatePartition>(std::move(empty_data)));
      auto& partition = *gstate.partitions.back();
      partition.exported_data = std::move(gstate.uncombined_exported_data[i]);
      if (partition.exported_data) {
        gstate.count_before_combining += partition.exported_data->Count();
        gstate.max_partition_size =
          std::max(gstate.max_partition_size,
                   RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER *
                     partition.exported_data->SizeInBytes());
      }
    }
    gstate.uncombined_exported_data.clear();
  } else if (gstate.uncombined_data) {
    auto& uncombined_data = *gstate.uncombined_data;
    gstate.count_before_combining = uncombined_data.Count();

    // If true there is no need to combine, it was all done by a single thread
    // in a single HT. This is the case when only one thread contributed data
    // and the HT never overflowed its capacity (which would have caused
    // Abandon() to be called, creating duplicates).
    const auto single_ht =
      !gstate.external && gstate.active_threads == 1 && !gstate.any_abandoned;

    auto& uncombined_partition_data = uncombined_data.GetPartitions();
    const auto n_partitions = uncombined_partition_data.size();
    gstate.partitions.reserve(n_partitions);
    for (idx_t i = 0; i < n_partitions; i++) {
      auto& partition = uncombined_partition_data[i];
      auto partition_size =
        partition->SizeInBytes() +
        GroupedAggregateHashTable::GetCapacityForCount(partition->Count()) *
          sizeof(ht_entry_t);

      gstate.partitions.emplace_back(
        std::make_unique<AggregatePartition>(std::move(partition)));
      if (!gstate.uncombined_exported_data.empty()) {
        D_ASSERT(gstate.uncombined_exported_data.size() == n_partitions);
        gstate.partitions.back()->exported_data =
          std::move(gstate.uncombined_exported_data[i]);
        if (gstate.partitions.back()->exported_data) {
          gstate.count_before_combining +=
            gstate.partitions.back()->exported_data->Count();
          partition_size +=
            RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER *
            gstate.partitions.back()->exported_data->SizeInBytes();
        }
      }
      gstate.max_partition_size =
        std::max(gstate.max_partition_size, partition_size);
      if (single_ht) {
        gstate.finalize_done++;
        gstate.partitions.back()->finalized = true;
        gstate.partitions.back()->state =
          AggregatePartitionState::READY_TO_SCAN;
      }
    }
  } else {
    gstate.count_before_combining = 0;
  }

  // Minimum of combining one partition at a time
  gstate.temporary_memory_state->SetMinimumReservation(
    gstate.stored_allocators_size + gstate.max_partition_size);
  // Set size to 0 until the scan actually starts
  gstate.temporary_memory_state->SetZero();
  gstate.finalized = true;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
idx_t RadixPartitionedHashTable::MaxThreads(GlobalSinkState& sink_p) const {
  auto& sink = downCast<RadixHTGlobalSinkState>(sink_p);
  if (sink.partitions.empty()) {
    return 0;
  }

  idx_t filled = 0;
  for (auto& partition : sink.partitions) {
    if ((partition->data && partition->data->Count() != 0) ||
        (partition->exported_data && partition->exported_data->Count() != 0)) {
      filled++;
    }
  }
  const auto max_threads =
    std::clamp<idx_t>(filled, 1, TaskScheduler::QueryThreads(sink.context));
  sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
    sink.context,
    sink.stored_allocators_size + max_threads * sink.max_partition_size);

  // we cannot spill aggregate state memory
  const auto usable_memory =
    sink.temporary_memory_state->GetReservation() > sink.stored_allocators_size
      ? sink.temporary_memory_state->GetReservation() -
          sink.stored_allocators_size
      : 0;
  // This many partitions will fit given our reservation (at least 1))
  const auto partitions_fit =
    std::max<idx_t>(usable_memory / sink.max_partition_size, 1);

  // Minimum of the two
  return std::min<idx_t>(partitions_fit, max_threads);
}

void RadixPartitionedHashTable::SetMultiScan(GlobalSinkState& sink_p) {
  auto& sink = downCast<RadixHTGlobalSinkState>(sink_p);
  sink.scan_pin_properties = TupleDataPinProperties::UNPIN_AFTER_DONE;
}

enum class RadixHTSourceTaskType : uint8_t {
  NO_TASK,
  FINALIZE,
  SCAN,
};

class RadixHTLocalSourceState;

class RadixHTGlobalSourceState : public GlobalSourceState {
 public:
  RadixHTGlobalSourceState(ClientContext& context,
                           const RadixPartitionedHashTable& radix_ht);

  //! Assigns a task to a local source state
  SourceResultType AssignTask(RadixHTGlobalSinkState& sink,
                              RadixHTLocalSourceState& lstate,
                              InterruptState& interrupt_state);

 public:
  //! The client context
  ClientContext& context;
  //! For synchronizing the source phase
  std::atomic<bool> finished;

  //! Column ids for scanning
  std::vector<column_t> column_ids;

  //! For synchronizing tasks
  std::atomic<idx_t> task_idx;
  std::atomic<idx_t> task_done;
  //! Scan progress: the partitions whose scan started, the rows in these
  //! partitions, and the rows scanned
  std::atomic<idx_t> started_partitions;
  std::atomic<idx_t> started_rows;
  std::atomic<idx_t> scanned_rows;
  //! The scan progress estimate drops when a larger partition starts scanning
  MonotonicProgress scan_progress;
};

enum class RadixHTScanStatus : uint8_t {
  INIT,
  IN_PROGRESS,
  DONE,
};

class RankedRows {
 public:
  virtual ~RankedRows() = default;
  virtual void Reset() = 0;
  virtual void Add(GroupRank& rank, DataChunk& values,
                   const data_ptr_t* rows) = 0;
  virtual void Finish(GroupRank& rank, std::vector<data_ptr_t>& rows) = 0;
};

template<typename CODEC>
class BufferedRankedRows final : public RankedRows {
 public:
  BufferedRankedRows(Allocator& allocator, const GroupRank& rank)
    : buffer(allocator, rank.key_width, rank.limit),
      filter(allocator, rank.types, rank.order),
      sel(STANDARD_VECTOR_SIZE) {
    admitted.InitializeEmpty(rank.types);
  }

  void Reset() final { buffer.Reset(); }

  void Add(GroupRank& rank, DataChunk& values, const data_ptr_t* rows) final {
    auto count = values.size();
    std::reference_wrapper<DataChunk> keys = values;
    if (filter.Refresh(rank.boundary)) {
      const auto kept = filter.Admit(values, sel);
      if (kept == 0) {
        return;
      }
      if (kept < count) {
        admitted.Slice(values, sel, kept);
        for (idx_t i = 0; i < kept; i++) {
          admitted_rows[i] = rows[sel.get_index(i)];
        }
        rows = admitted_rows;
        count = kept;
        keys = admitted;
      }
    }
    const auto encoded = buffer.Encode(keys.get(), rank.order);
    for (idx_t i = 0; i < count; i++) {
      encoded[i].SetPayload(rows[i]);
    }
    if (buffer.Add(encoded, count)) {
      rank.boundary.Update(buffer.LimitBytes());
    }
  }

  void Finish(GroupRank& rank, std::vector<data_ptr_t>& rows) final {
    buffer.Finish(rank.boundary);
    rows.clear();
    for (auto& key : buffer.Keys()) {
      rows.push_back(key.GetPayload());
    }
  }

 private:
  GroupSortKeyBuffer<CODEC> buffer;
  SortKeyBoundaryFilter filter;
  DataChunk admitted;
  SelectionVector sel;
  data_ptr_t admitted_rows[STANDARD_VECTOR_SIZE];
};

static std::unique_ptr<RankedRows> CreateRankedRows(Allocator& allocator,
                                                    const GroupRank& rank) {
  return CreateForSortKeyWidth<
    BufferedRankedRows, RankedRows, SortKeyType::PAYLOAD_FIXED_16,
    SortKeyType::PAYLOAD_FIXED_24, SortKeyType::PAYLOAD_FIXED_32>(
    rank.key_width, allocator, rank);
}

struct GroupRankSource {
  GroupRankSource(Allocator& allocator, const GroupRank& rank,
                  const TupleDataLayout& layout) {
    chunk.Initialize(allocator, rank.types);
    if (!rank.group_columns.empty()) {
      TupleDataCollection::InitializeChunkState(gather_state, layout.GetTypes(),
                                                rank.group_columns);
    }
  }

  DataChunk chunk;
  TupleDataChunkState gather_state;
  std::unique_ptr<RankedRows> ranked;
  std::vector<data_ptr_t> rows;
  idx_t emitted = 0;
};

struct HashSlice {
  idx_t operator()(const hash_t hash) const { return (hash >> shift) & mask; }

  idx_t shift = 0;
  idx_t mask = 0;
};

struct HashSet {
  using Bucket = irs::simd::U64x4;

  bool Insert(const hash_t hash) const {
    auto bucket = hash & mask;
    while (true) {
      const auto slots = irs::simd::Load<Bucket>(entries + bucket);
      const uint32_t found = irs::simd::MoveMask(slots == hash);
      const uint32_t usable = found | irs::simd::MoveMask(slots == hash_t(0));
      if (usable != 0) [[likely]] {
        entries[bucket + std::countr_zero(usable)] = hash;
        return found == 0;
      }
      bucket = (bucket + irs::simd::kLanes<Bucket>)&mask;
    }
  }

  hash_t* entries = nullptr;
  idx_t mask = 0;
};

class GroupCounter {
 public:
  explicit GroupCounter(ClientContext& context) : context(context) {}

  void Start(const idx_t rows, const idx_t radix_bits, const idx_t slice_bits) {
    values = 0;
    has_zero = false;
    has_null = false;
    slice = {RadixPartitioning::Shift(radix_bits + slice_bits),
             (idx_t(1) << slice_bits) - 1};
    hash_count = 0;
    if (slice.mask == 0) {
      set = EmptySet(rows);
      return;
    }
    slice_counts.fill(0);
    Reserve(hashes, rows);
  }

  void Add(const TupleDataLayout& layout, const data_ptr_t rows[],
           const idx_t count) {
    const auto hash_offset = layout.GetOffsets()[layout.ColumnCount() - 1];
    irs::Resolve(layout.CanHaveNull(), [&]<bool NULLABLE> IRS_FORCE_INLINE {
      irs::Resolve(slice.mask != 0, [&]<bool SLICED> IRS_FORCE_INLINE {
        Add<NULLABLE, SLICED>(rows, count, hash_offset);
      });
    });
  }

  void Finish() {
    const auto slice_of = slice;
    if (slice_of.mask == 0) {
      return;
    }
    const auto count = hash_count;
    Reserve(sliced, count);
    const auto source = Data(hashes);
    const auto target = Data(sliced);
    std::array<idx_t, MAX_SLICES> ends;
    std::exclusive_scan(slice_counts.begin(), slice_counts.end(), ends.begin(),
                        idx_t(0));
    for (idx_t i = 0; i < count; i++) {
      target[ends[slice_of(source[i])]++] = source[i];
    }
    for (idx_t i = 0; i <= slice_of.mask; i++) {
      context.InterruptCheck();
      const auto slice_set = EmptySet(slice_counts[i]);
      values += std::count_if(
        target + ends[i] - slice_counts[i], target + ends[i],
        [&](const hash_t hash) { return slice_set.Insert(hash); });
    }
  }

  idx_t Count() const { return values + has_zero + has_null; }
  bool HasNull() const { return has_null; }

 private:
  static constexpr idx_t MAX_SLICES =
    idx_t(1) << RadixHTConfig::MAXIMUM_FINALIZE_SLICE_BITS;

  static hash_t* Data(AllocatedData& data) {
    return reinterpret_cast<hash_t*>(data.get());
  }

  void Reserve(AllocatedData& data, const idx_t count) {
    const auto size = count * sizeof(hash_t);
    if (data.GetSize() < size) {
      data.Reset();
      data = BufferAllocator::Get(context).TryAllocateHuge(size);
    }
  }

  HashSet EmptySet(const idx_t count) {
    const auto capacity = GroupedAggregateHashTable::GetCapacityForCount(count);
    Reserve(entries, capacity);
    std::fill_n(Data(entries), capacity, hash_t(0));
    return {Data(entries), capacity - irs::simd::kLanes<HashSet::Bucket>};
  }

  template<bool NULLABLE, bool SLICED>
  void Add(const data_ptr_t rows[], const idx_t count,
           const idx_t hash_offset) {
    const auto partition_set = set;
    const auto slice_of = slice;
    const auto added = Data(hashes) + hash_count;
    idx_t nulls = 0;
    idx_t zeros = 0;
    idx_t new_values = 0;
    for (idx_t i = 0; i < count; i++) {
      auto hash = Load<hash_t>(rows[i] + hash_offset);
      if constexpr (NULLABLE) {
        const auto valid =
          TupleDataLayout::ValidityBytes::RowIsValid(*rows[i], 0);
        nulls += !valid;
        hash = valid ? hash : 0;
      }
      if constexpr (SLICED) {
        added[i - zeros] = hash;
        slice_counts[slice_of(hash)]++;
      } else {
        new_values += partition_set.Insert(hash);
      }
      zeros += hash == 0;
    }
    has_null |= nulls != 0;
    has_zero |= zeros != nulls;
    if constexpr (SLICED) {
      slice_counts[0] -= zeros;
      hash_count += count - zeros;
    } else {
      values += new_values;
    }
  }

  ClientContext& context;
  AllocatedData entries;
  AllocatedData hashes;
  AllocatedData sliced;
  HashSet set;
  HashSlice slice;
  idx_t hash_count = 0;
  idx_t values = 0;
  bool has_zero = false;
  bool has_null = false;
  std::array<idx_t, MAX_SLICES> slice_counts;
};

class RadixHTLocalSourceState : public LocalSourceState {
 public:
  explicit RadixHTLocalSourceState(ExecutionContext& context,
                                   const RadixPartitionedHashTable& radix_ht);
  void ResetForReuse();

 public:
  //! Do the work this thread has been assigned
  void ExecuteTask(RadixHTGlobalSinkState& sink,
                   RadixHTGlobalSourceState& gstate, DataChunk& chunk);
  //! Whether this thread has finished the work it has been assigned
  bool TaskFinished();

 private:
  //! Execute the finalize or scan task
  void Finalize(RadixHTGlobalSinkState& sink, RadixHTGlobalSourceState& gstate);
  void CountGroups(ClientContext& context, AggregatePartition& partition,
                   idx_t radix_bits, idx_t max_slice_bits);
  void CombinePruned(RadixHTGlobalSinkState& sink,
                     RadixHTGlobalSourceState& gstate,
                     AggregatePartition& partition, idx_t radix_bits,
                     idx_t max_slice_bits);
  void Scan(RadixHTGlobalSinkState& sink, RadixHTGlobalSourceState& gstate,
            DataChunk& chunk);
  void ScanCounted(RadixHTGlobalSinkState& sink,
                   RadixHTGlobalSourceState& gstate,
                   AggregatePartition& partition, DataChunk& chunk);
  void SelectRanked(RadixHTGlobalSinkState& sink,
                    RadixHTGlobalSourceState& gstate,
                    AggregatePartition& partition);
  void RankRows(GroupRank& rank, RankedRows& ranked, TupleDataCollection& data,
                Vector& rows, idx_t count);
  void PublishFloor(GroupPruning& pruning);
  void ScanRanked(RadixHTGlobalSinkState& sink,
                  RadixHTGlobalSourceState& gstate,
                  AggregatePartition& partition, DataChunk& chunk);
  void EndScan(RadixHTGlobalSinkState& sink, RadixHTGlobalSourceState& gstate,
               AggregatePartition& partition);

 public:
  //! Current status of a Scan
  RadixHTScanStatus scan_status;
  //! Current task and index
  RadixHTSourceTaskType task;
  idx_t task_idx;

  //! Thread-local HT that is re-used to Finalize
  std::unique_ptr<GroupedAggregateHashTable> ht;
  std::unique_ptr<GroupCounter> counter;

 private:
  //! Allocator and layout for finalizing state
  TupleDataLayout layout;
  ArenaAllocator aggregate_allocator;
  RowOperationsState row_state;

  //! State and chunk for scanning
  TupleDataScanState scan_state;
  DataChunk scan_chunk;
  idx_t scan_row_offset = 0;
  DataChunk location_chunk;
  Vector alive_row_locations;
  std::vector<std::unique_ptr<Vector>> alive_cast_vectors;
  SelectionVector bound_sel{STANDARD_VECTOR_SIZE};
  std::unique_ptr<GroupLimitBoundFilter> bound;
  std::unique_ptr<TopCandidates> candidates;
  idx_t candidates_partition = DConstants::INVALID_INDEX;
  std::unique_ptr<RowBins> bins;
  std::vector<int64_t> top_amounts;
  std::unique_ptr<GroupRankSource> rank_source;
  bool ranked = false;
};

std::unique_ptr<GlobalSourceState>
RadixPartitionedHashTable::GetGlobalSourceState(ClientContext& context) const {
  return std::make_unique<RadixHTGlobalSourceState>(context, *this);
}

std::unique_ptr<LocalSourceState>
RadixPartitionedHashTable::GetLocalSourceState(
  ExecutionContext& context) const {
  return std::make_unique<RadixHTLocalSourceState>(context, *this);
}

void RadixPartitionedHashTable::ResetGlobalSourceState(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<RadixHTGlobalSourceState>(gstate_p);
  gstate.finished = false;
  gstate.task_idx = 0;
  gstate.task_done = 0;
  gstate.started_partitions = 0;
  gstate.started_rows = 0;
  gstate.scanned_rows = 0;
  gstate.scan_progress.Reset();
}

RadixHTGlobalSourceState::RadixHTGlobalSourceState(
  ClientContext& context_p, const RadixPartitionedHashTable& radix_ht)
  : context(context_p),
    finished(false),
    column_ids(radix_ht.ReadGroupColumns()),
    task_idx(0),
    task_done(0),
    started_partitions(0),
    started_rows(0),
    scanned_rows(0) {}

SourceResultType RadixHTGlobalSourceState::AssignTask(
  RadixHTGlobalSinkState& sink, RadixHTLocalSourceState& lstate,
  InterruptState& interrupt_state) {
  // First, try to get a partition index
  lstate.task_idx = task_idx++;
  if (finished || lstate.task_idx >= sink.partitions.size()) {
    lstate.ht.reset();
    lstate.counter.reset();
    return SourceResultType::FINISHED;
  }

  // We got a partition index
  auto& partition = *sink.partitions[lstate.task_idx];
  const absl::MutexLock partition_guard{partition.lock};
  switch (partition.state) {
    case AggregatePartitionState::READY_TO_FINALIZE:
      partition.state = AggregatePartitionState::FINALIZE_IN_PROGRESS;
      lstate.task = RadixHTSourceTaskType::FINALIZE;
      return SourceResultType::HAVE_MORE_OUTPUT;
    case AggregatePartitionState::FINALIZE_IN_PROGRESS:
      lstate.task = RadixHTSourceTaskType::SCAN;
      lstate.scan_status = RadixHTScanStatus::INIT;
      return partition.BlockSource(interrupt_state);
    case AggregatePartitionState::READY_TO_SCAN:
      lstate.task = RadixHTSourceTaskType::SCAN;
      lstate.scan_status = RadixHTScanStatus::INIT;
      return SourceResultType::HAVE_MORE_OUTPUT;
    default:
      throw InternalException(
        "Unexpected AggregatePartitionState in "
        "RadixHTLocalSourceState::Finalize!");
  }
}

RadixHTLocalSourceState::RadixHTLocalSourceState(
  ExecutionContext& context, const RadixPartitionedHashTable& radix_ht)
  : layout(radix_ht.GetLayout().Copy()),
    aggregate_allocator(BufferAllocator::Get(context.client)),
    row_state(aggregate_allocator),
    alive_row_locations(LogicalType::POINTER) {
  scan_chunk.Initialize(BufferAllocator::Get(context.client),
                        radix_ht.ScanChunkTypes());
  alive_cast_vectors.resize(radix_ht.group_types.size());
  ResetForReuse();
}

void RadixHTLocalSourceState::ResetForReuse() {
  task = RadixHTSourceTaskType::NO_TASK;
  task_idx = DConstants::INVALID_INDEX;
  ht.reset();
  scan_status = RadixHTScanStatus::DONE;
  aggregate_allocator.Reset();
  row_state.addresses.reset();
  scan_state.Reset();
  scan_chunk.Reset();
  counter.reset();
  bound.reset();
  candidates.reset();
  candidates_partition = DConstants::INVALID_INDEX;
  bins.reset();
  top_amounts.clear();
  rank_source.reset();
  ranked = false;
}

void RadixPartitionedHashTable::ResetLocalSourceState(
  ExecutionContext& context, LocalSourceState& lstate_p) const {
  auto& lstate = downCast<RadixHTLocalSourceState>(lstate_p);
  lstate.ResetForReuse();
}

void RadixHTLocalSourceState::ExecuteTask(RadixHTGlobalSinkState& sink,
                                          RadixHTGlobalSourceState& gstate,
                                          DataChunk& chunk) {
  D_ASSERT(task != RadixHTSourceTaskType::NO_TASK);
  switch (task) {
    case RadixHTSourceTaskType::FINALIZE:
      Finalize(sink, gstate);
      break;
    case RadixHTSourceTaskType::SCAN:
      Scan(sink, gstate, chunk);
      break;
    default:
      throw InternalException(
        "Unexpected RadixHTSourceTaskType in ExecuteTask!");
  }
}

static idx_t FinalizeCapacityLimit(ClientContext& context,
                                   const TupleDataCollection& data) {
  const auto n_threads = TaskScheduler::QueryThreads(context);
  const auto memory_limit =
    BufferManager::GetBufferManager(context).GetMaxMemory();
  const idx_t thread_limit =
    LossyNumericCast<idx_t>(0.6 * double(memory_limit) / double(n_threads));
  const idx_t size_per_entry =
    data.SizeInBytes() / std::max<idx_t>(data.Count(), 1) +
    idx_t(GroupedAggregateHashTable::LOAD_FACTOR * sizeof(ht_entry_t));
  return std::max(std::bit_ceil(thread_limit / size_per_entry),
                  GroupedAggregateHashTable::InitialCapacity());
}

static idx_t FinalizeSliceBits(const TupleDataLayout& layout, const idx_t rows,
                               const idx_t table_groups,
                               const idx_t max_slice_bits) {
  idx_t bits = 0;
  while (layout.AllConstant() && (rows >> bits) > table_groups &&
         bits < max_slice_bits) {
    bits++;
  }
  return bits;
}

void RadixHTLocalSourceState::CombinePruned(RadixHTGlobalSinkState& sink,
                                            RadixHTGlobalSourceState& gstate,
                                            AggregatePartition& partition,
                                            const idx_t radix_bits,
                                            const idx_t max_slice_bits) {
  auto& pruning = *sink.pruning;
  const auto& layout = sink.radix_ht.GetLayout();
  if (!bins) {
    bins = std::make_unique<RowBins>(pruning, layout);
  }
  const auto ranks = sink.rank != nullptr;
  const auto row_count = partition.data->Count();
  const auto table_groups = sink.config.sink_capacity;
  const auto mean_amount =
    pruning.MeanAmount(sink.sink_rows, sink.count_before_combining);
  const auto may_pack =
    pruning.value.amount == PrunedAmount::COUNT && row_count > table_groups &&
    layout.GetRowWidth() >= RadixHTConfig::ROW_WIDTH_THRESHOLD_ONE;
  auto group_rows = bins->RowsPerGroup(*partition.data);
  const auto fits_table = [&] {
    return double(row_count) <= group_rows * double(table_groups);
  };
  const auto slice_bits_for = [&](const idx_t rows) {
    return FinalizeSliceBits(layout, rows, table_groups, max_slice_bits);
  };

  auto may_filter = true;
  auto filtered =
    bins->Prepare(row_count, mean_amount, group_rows, may_pack, row_count);
  auto heaviest_first = false;
  auto merged_rows = row_count;
  if (filtered) {
    may_filter = false;
    bins->Add(*partition.data, true);
    merged_rows = bins->KeptRows(row_count);
    filtered = 2 * merged_rows <= row_count;
    merged_rows = filtered ? merged_rows : row_count;
    heaviest_first = filtered && ranks && merged_rows > table_groups &&
                     bins->MergeHeaviestFirst();
    merged_rows = heaviest_first ? bins->KeptRows(row_count) : merged_rows;
  }
  const auto skewed =
    ranks &&
    sink.count_before_combining<sink.sink_rows&& double(pruning.Floor())>
      mean_amount;
  const auto awaits_floor = may_filter && (skewed || (ranks && may_pack));
  auto decides_later =
    !filtered && row_count > table_groups && (awaits_floor || fits_table());
  const auto merges_unsliced =
    decides_later || heaviest_first || (filtered && bins->Packed());
  const auto slice_bits = merges_unsliced ? 0 : slice_bits_for(merged_rows);

  const auto capacity_limit =
    FinalizeCapacityLimit(gstate.context, *partition.data);
  const auto capacity_for = [&](const idx_t groups) {
    return std::min<idx_t>(
      GroupedAggregateHashTable::GetCapacityForCount(groups), capacity_limit);
  };
  const auto capacity =
    capacity_for(decides_later ? table_groups : merged_rows >> slice_bits);
  if (!ht) {
    ht = sink.radix_ht.CreateHT(gstate.context, capacity, 0);
  } else {
    ht->Abandon(capacity);
  }

  partition.combine_chunk_count = partition.data->ChunkCount();
  partition.combined_in_place = true;
  if (ranks) {
    if (!candidates) {
      candidates = std::make_unique<TopCandidates>(pruning);
    }
    candidates->Reset(row_count);
    candidates_partition = task_idx;
  }
  GroupedAggregateHashTable::PartitionChunks chunks(*ht, partition.data,
                                                    partition.alive, ranks);
  const auto active_bins = [&] {
    return filtered ? optional_ptr<const RowBins>(bins.get())
                    : optional_ptr<const RowBins>();
  };
  const auto slice = [&](const idx_t bits) {
    chunks.Slice(bits, radix_bits, active_bins());
    if (ranks) {
      candidates->Reset(chunks.UnfinishedRows());
    }
  };
  const auto start_filter = [&] {
    if (!may_filter || 2 * chunks.PendingRows() < chunks.UnfinishedRows()) {
      return;
    }
    if (chunks.FinishedGroups() != 0) {
      group_rows =
        double(chunks.FinishedRows()) / double(chunks.FinishedGroups());
    }
    if (!bins->Prepare(chunks.UnfinishedRows(), mean_amount, group_rows,
                       may_pack && !chunks.Sliced(),
                       chunks.Sliced() ? 0 : row_count)) {
      return;
    }
    may_filter = false;
    chunks.AddUnfinished(*bins);
    filtered =
      2 * bins->KeptRows(chunks.UnfinishedRows()) <= chunks.UnfinishedRows();
  };
  const auto next = [&] {
    if (chunks.Next()) {
      return true;
    }
    if (!heaviest_first) {
      return false;
    }
    heaviest_first = false;
    candidates->Refresh();
    bins->MergeRest();
    chunks.NextRound();
    const auto bits = slice_bits_for(bins->KeptRows(row_count));
    if (bits != 0) {
      bins->MergeAll();
      slice(bits);
    }
    return chunks.Next();
  };
  validity_t kept[ValidityMask::STANDARD_ENTRY_COUNT];
  validity_t dropped[ValidityMask::STANDARD_ENTRY_COUNT];
  SelectionVector kept_rows(STANDARD_VECTOR_SIZE);
  const auto merge = [&]() -> idx_t {
    const auto count = chunks.Count();
    const auto offset = chunks.Offset();
    if (!filtered) {
      chunks.LocateRows();
      ht->CombineRows(chunks.Collection(), chunks.RowLocations(),
                      *FlatVector::IncrementalSelectionVector(), count,
                      partition.alive, offset);
      return count;
    }
    const auto by_position =
      !chunks.Sliced() && bins->KnowsPositions() && !layout.HasDestructor();
    if (!by_position) {
      chunks.LocateRows();
    }
    const auto rows = chunks.Rows();
    const auto position =
      chunks.Sliced() ? optional_idx() : optional_idx(offset);
    const auto merged = bins->Keep(position, rows, count, kept, dropped);
    if (merged != count) {
      ht->DropRows(rows, dropped, count, partition.alive, offset);
    }
    if (merged != 0) {
      if (by_position) {
        chunks.LocateRows();
      }
      kept_rows.SelectMask(kept, count);
      ht->CombineRows(chunks.Collection(), chunks.RowLocations(), kept_rows,
                      merged, partition.alive, offset);
    }
    return merged;
  };
  if (slice_bits != 0) {
    chunks.Slice(slice_bits, radix_bits, active_bins());
  }
  while (next()) {
    const auto merged = merge();
    partition.combined_chunks.fetch_add(1, std::memory_order_relaxed);
    if (ranks && merged != 0) {
      candidates->Offer(ht->CombinedGroups(), ht->CombinedRows(), merged);
    }
    start_filter();
    if (!decides_later || chunks.PendingRows() == 0 ||
        ht->Count() + STANDARD_VECTOR_SIZE <= ht->ResizeThreshold()) {
      continue;
    }
    if (ranks) {
      candidates->Refresh();
    }
    decides_later = false;
    start_filter();
    const auto kept_of = [&](const idx_t rows) {
      return filtered ? bins->KeptRows(rows) : rows;
    };
    const auto bits = filtered && bins->Packed()
                        ? 0
                        : slice_bits_for(kept_of(chunks.UnfinishedRows()));
    const auto needed =
      capacity_for(ht->Count() + kept_of(chunks.PendingRows()));
    if (bits != 0) {
      slice(bits);
    } else if (needed > ht->Capacity()) {
      ht->Resize(needed);
    }
  }
  partition.group_count = chunks.Finish();
  if (ranks && partition.group_count <= sink.rank->limit) {
    partition.data->Unpin();
  }
}

void RadixHTLocalSourceState::CountGroups(ClientContext& context,
                                          AggregatePartition& partition,
                                          const idx_t radix_bits,
                                          const idx_t max_slice_bits) {
  if (!counter) {
    counter = std::make_unique<GroupCounter>(context);
  }
  auto& data = *partition.data;
  partition.combine_chunk_count = data.ChunkCount();
  const auto cached_groups = GroupedAggregateHashTable::ResizeThreshold(
    PREFETCH_MIN_BYTES / sizeof(hash_t));
  counter->Start(
    data.Count(), radix_bits,
    FinalizeSliceBits(layout, data.Count(), cached_groups, max_slice_bits));
  data.InitializeScan(scan_state, std::vector<column_t>(),
                      TupleDataPinProperties::DESTROY_AFTER_DONE);
  while (data.Scan(scan_state, location_chunk)) {
    context.InterruptCheck();
    counter->Add(
      layout,
      FlatVector::GetData<data_ptr_t>(scan_state.chunk_state.row_locations),
      location_chunk.size());
    partition.combined_chunks.fetch_add(1, std::memory_order_relaxed);
  }
  data.Reset();
  counter->Finish();
  partition.group_count = counter->Count();
  partition.has_null_group = counter->HasNull();
  partition.counted = true;
}

void RadixHTLocalSourceState::Finalize(RadixHTGlobalSinkState& sink,
                                       RadixHTGlobalSourceState& gstate) {
  D_ASSERT(task == RadixHTSourceTaskType::FINALIZE);
  D_ASSERT(scan_status != RadixHTScanStatus::IN_PROGRESS);
  auto& partition = *sink.partitions[task_idx];

  // When a partition holds exported states, it gets a fresh HT so that its
  // arena can be released as soon as the partition has been scanned
  const auto imports_states = partition.exported_data != nullptr;
  const auto radix_bits =
    RadixPartitioning::RadixBitsOfPowerOfTwo(sink.partitions.size());
  const auto max_slice_bits =
    std::min(RadixHTConfig::MAXIMUM_FINALIZE_SLICE_BITS,
             RadixPartitioning::MAX_RADIX_BITS -
               std::min(radix_bits, RadixPartitioning::MAX_RADIX_BITS));
  const auto in_place =
    !imports_states &&
    absl::c_none_of(sink.radix_ht.GetLayout().GetTypes(),
                    [](const LogicalType& type) {
                      return TypeVisitor::Contains(type, LogicalTypeId::ARRAY);
                    });
  if (sink.radix_ht.CountsGroups()) {
    CountGroups(gstate.context, partition, radix_bits, max_slice_bits);
  } else if (in_place && sink.Pruning()) {
    CombinePruned(sink, gstate, partition, radix_bits, max_slice_bits);
  } else {
    const auto slice_bits =
      imports_states
        ? 0
        : FinalizeSliceBits(sink.radix_ht.GetLayout(), partition.data->Count(),
                            sink.config.sink_capacity, max_slice_bits);
    const auto fresh_ht = !ht || imports_states;
    if (fresh_ht) {
      // This capacity would always be sufficient for all data
      const auto exported_count =
        partition.exported_data ? partition.exported_data->Count() : 0;
      const auto capacity = GroupedAggregateHashTable::GetCapacityForCount(
        (partition.data->Count() >> slice_bits) + exported_count);
      // However, we will limit the initial capacity so we don't do a huge
      // over-allocation
      ht = sink.radix_ht.CreateHT(
        gstate.context,
        std::min(capacity,
                 FinalizeCapacityLimit(gstate.context, *partition.data)),
        0);
    } else {
      ht->Abandon();
    }

    // Now combine the uncombined data using this thread's HT
    partition.combine_chunk_count = partition.data->ChunkCount();
    partition.combined_in_place = in_place;
    if (in_place) {
      GroupedAggregateHashTable::PartitionChunks chunks(*ht, partition.data,
                                                        partition.alive);
      if (slice_bits != 0) {
        chunks.Slice(slice_bits, radix_bits);
      }
      while (chunks.Next()) {
        chunks.LocateRows();
        ht->CombineRows(chunks.Collection(), chunks.RowLocations(),
                        *FlatVector::IncrementalSelectionVector(),
                        chunks.Count(), partition.alive, chunks.Offset());
        partition.combined_chunks.fetch_add(1, std::memory_order_relaxed);
      }
      partition.group_count = chunks.Finish();
    } else {
      ht->Combine(*partition.data, &partition.combined_chunks);
    }
  }
  if (partition.exported_data) {
    // Rebuild the exported states on an arena of their own, one chunk at a
    // time, and combine them like the rest. Combining may steal from the
    // imported states, so the arena lives until the scan is done.
    partition.import_allocator =
      std::make_shared<ArenaAllocator>(BufferAllocator::Get(gstate.context));
    AggregateStateSpilling::ImportStates(
      gstate.context, sink.radix_ht.GetLayoutPtr(), *sink.spill_plan,
      *partition.exported_data, *partition.import_allocator,
      [&](TupleDataCollection& imported) { ht->Combine(imported); });
    partition.exported_data.reset();
  }
  partition.finalized = true;

  if (!in_place) {
    // Move the combined data back to the partition
    partition.data = std::make_unique<TupleDataCollection>(
      BufferManager::GetBufferManager(gstate.context),
      sink.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE, nullptr,
      gstate.context);
    auto combined = ht->AcquirePartitionedData();
    absl::Cleanup destroy = [&] {
      GroupedAggregateHashTable::DestroyStates(*combined);
    };
    partition.data->Combine(*combined->GetPartitions()[0]);
    std::move(destroy).Cancel();
    partition.group_count = partition.data->Count();
  }

  // Update thread-global state
  const absl::MutexLock guard{sink.lock};
  if (imports_states) {
    // The arena only holds this partition's states, release it once the
    // partition is scanned
    partition.allocator = ht->GetAggregateAllocator();
  } else if (!partition.counted) {
    sink.stored_allocators.emplace_back(ht->GetAggregateAllocator());
  }
  const auto finalizes_done = ++sink.finalize_done;
  D_ASSERT(finalizes_done <= sink.partitions.size());
  if (finalizes_done == sink.partitions.size()) {
    // All finalizes are done, set remaining size to 0
    sink.temporary_memory_state->SetZero();
  }

  // Update partition state
  const absl::MutexLock partition_guard{partition.lock};
  partition.state = AggregatePartitionState::READY_TO_SCAN;
  partition.UnblockTasks();

  // This thread will scan the partition
  task = RadixHTSourceTaskType::SCAN;
  scan_status = RadixHTScanStatus::INIT;
}

void RadixHTLocalSourceState::Scan(RadixHTGlobalSinkState& sink,
                                   RadixHTGlobalSourceState& gstate,
                                   DataChunk& chunk) {
  D_ASSERT(task == RadixHTSourceTaskType::SCAN);
  D_ASSERT(scan_status != RadixHTScanStatus::DONE);

  auto& partition = *sink.partitions[task_idx];
  D_ASSERT(partition.state == AggregatePartitionState::READY_TO_SCAN);
  auto& data_collection = *partition.data;

  if (scan_status == RadixHTScanStatus::INIT) {
    scan_status = RadixHTScanStatus::IN_PROGRESS;
    scan_row_offset = 0;
    gstate.started_rows.fetch_add(partition.group_count,
                                  std::memory_order_relaxed);
    gstate.started_partitions.fetch_add(1, std::memory_order_relaxed);
    ranked = sink.rank && partition.group_count > sink.rank->limit;
    if (ranked) {
      SelectRanked(sink, gstate, partition);
    } else if (!partition.counted) {
      data_collection.InitializeScan(scan_state,
                                     partition.combined_in_place
                                       ? std::vector<column_t>()
                                       : gstate.column_ids,
                                     sink.scan_pin_properties);
    }
  }
  if (partition.counted) {
    ScanCounted(sink, gstate, partition, chunk);
    return;
  }
  if (ranked) {
    ScanRanked(sink, gstate, partition, chunk);
    return;
  }

  auto row_locations = &scan_state.chunk_state.row_locations;
  while (true) {
    if (!data_collection.Scan(scan_state, partition.combined_in_place
                                            ? location_chunk
                                            : scan_chunk)) {
      EndScan(sink, gstate, partition);
      return;
    }
    if (!partition.combined_in_place) {
      break;
    }
    const auto chunk_count = location_chunk.size();
    const auto alive_count = GroupedAggregateHashTable::SelectAlive(
      partition.alive, scan_row_offset,
      FlatVector::GetData<data_ptr_t>(scan_state.chunk_state.row_locations),
      chunk_count, FlatVector::GetDataMutable<data_ptr_t>(alive_row_locations));
    scan_row_offset += chunk_count;
    if (alive_count == 0) {
      if (sink.scan_pin_properties ==
            TupleDataPinProperties::DESTROY_AFTER_DONE &&
          layout.HasDestructor()) {
        partition.destroyed_chunks++;
        partition.destroyed_rows = scan_row_offset;
      }
      continue;
    }
    FlatVector::SetSize(alive_row_locations, alive_count);
    scan_chunk.Reset();
    data_collection.Gather(
      alive_row_locations, *FlatVector::IncrementalSelectionVector(),
      alive_count, gstate.column_ids, scan_chunk,
      *FlatVector::IncrementalSelectionVector(), alive_cast_vectors);
    scan_chunk.SetChildCardinality(alive_count);
    row_locations = &alive_row_locations;
    break;
  }

  gstate.scanned_rows.fetch_add(scan_chunk.size(), std::memory_order_relaxed);

  RowOperations::FinalizeStates(row_state, layout, *row_locations, scan_chunk,
                                gstate.column_ids.size());

  if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE &&
      layout.HasDestructor()) {
    RowOperations::DestroyStates(row_state, layout, *row_locations);
    partition.destroyed_chunks++;
    partition.destroyed_rows = scan_row_offset;
  }

  sink.radix_ht.PopulateOutput(scan_chunk, chunk);
  if (!sink.group_bound) {
    return;
  }
  if (!bound) {
    bound = std::make_unique<GroupLimitBoundFilter>(
      BufferAllocator::Get(gstate.context), *sink.group_bound);
  }
  const auto kept = bound->Admit(*sink.group_bound, scan_chunk, bound_sel);
  if (kept == 0) {
    chunk.Reset();
  } else if (kept != chunk.size()) {
    chunk.Slice(bound_sel, kept);
  }
}

void RadixHTLocalSourceState::ScanCounted(RadixHTGlobalSinkState& sink,
                                          RadixHTGlobalSourceState& gstate,
                                          AggregatePartition& partition,
                                          DataChunk& chunk) {
  const auto rows_left = partition.group_count - scan_row_offset;
  if (rows_left == 0) {
    EndScan(sink, gstate, partition);
    return;
  }
  const auto returns_null = partition.has_null_group && rows_left == 1;
  const auto count = returns_null
                       ? 1
                       : std::min<idx_t>(STANDARD_VECTOR_SIZE,
                                         rows_left - partition.has_null_group);
  scan_row_offset += count;
  gstate.scanned_rows.fetch_add(count, std::memory_order_relaxed);

  scan_chunk.Reset();
  for (auto& group : scan_chunk.data) {
    std::fill_n(FlatVector::GetDataMutable(group),
                GetTypeIdSize(group.GetType().InternalType()), data_t(0));
    group.SetVectorType(VectorType::CONSTANT_VECTOR);
    ConstantVector::SetNull(group, returns_null);
  }
  scan_chunk.SetChildCardinality(count);
  sink.radix_ht.PopulateOutput(scan_chunk, chunk);
}

void RadixHTLocalSourceState::EndScan(RadixHTGlobalSinkState& sink,
                                      RadixHTGlobalSourceState& gstate,
                                      AggregatePartition& partition) {
  if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE) {
    partition.data->Reset();
    partition.allocator.reset();
    partition.import_allocator.reset();
  }
  scan_status = RadixHTScanStatus::DONE;
  const absl::MutexLock guard{sink.lock};
  if (++gstate.task_done == sink.partitions.size()) {
    gstate.finished = true;
  }
}

void RadixHTLocalSourceState::RankRows(GroupRank& rank, RankedRows& ranked,
                                       TupleDataCollection& data, Vector& rows,
                                       idx_t count) {
  auto& source = *rank_source;
  FlatVector::SetSize(rows, count_t(count));
  source.chunk.Reset();
  TupleDataCollection::ResetCachedCastVectors(source.gather_state,
                                              rank.group_columns);
  for (idx_t i = 0; i < rank.columns.size(); i++) {
    const auto& column = rank.columns[i];
    if (column.aggregate) {
      RowOperations::FinalizeState(row_state, layout, rows, column.index,
                                   source.chunk.data[i]);
    } else {
      data.Gather(rows, *FlatVector::IncrementalSelectionVector(), count,
                  rank.group_columns[column.index], source.chunk.data[i],
                  *FlatVector::IncrementalSelectionVector(),
                  source.gather_state.cached_cast_vectors[column.index].get());
    }
  }
  source.chunk.SetChildCardinality(count);
  ranked.Add(rank, source.chunk, FlatVector::GetData<data_ptr_t>(rows));
}

void RadixHTLocalSourceState::PublishFloor(GroupPruning& pruning) {
  const auto& rows = rank_source->rows;
  const auto published = top_amounts.size();
  top_amounts.resize(published + rows.size());
  pruning.ReadAmounts(rows.data(), rows.size(), top_amounts.data() + published,
                      std::numeric_limits<int64_t>::min());
  if (top_amounts.size() < pruning.limit) {
    return;
  }
  pruning.RaiseFloor(
    pruning.NthLargest(top_amounts.data(), top_amounts.size()));
  top_amounts.resize(pruning.limit);
}

void RadixHTLocalSourceState::SelectRanked(RadixHTGlobalSinkState& sink,
                                           RadixHTGlobalSourceState& gstate,
                                           AggregatePartition& partition) {
  auto& rank = *sink.rank;
  if (!rank_source) {
    rank_source = std::make_unique<GroupRankSource>(
      BufferAllocator::Get(gstate.context), rank, layout);
  }
  auto& source = *rank_source;
  source.emitted = 0;
  const auto offered =
    candidates_partition == task_idx && !candidates->GaveUp();
  candidates_partition = DConstants::INVALID_INDEX;
  idx_t candidate_count = 0;
  if (offered) {
    candidate_count = candidates->Finish();
    gstate.scanned_rows.fetch_add(partition.group_count,
                                  std::memory_order_relaxed);
    if (candidate_count <= rank.limit) {
      const auto candidate_rows = candidates->Rows();
      source.rows.assign(candidate_rows, candidate_rows + candidate_count);
      PublishFloor(*sink.pruning);
      return;
    }
  }
  if (source.ranked) {
    source.ranked->Reset();
  } else {
    source.ranked =
      CreateRankedRows(BufferAllocator::Get(gstate.context), rank);
  }
  auto& ranked = *source.ranked;
  auto& data_collection = *partition.data;
  if (offered) {
    const auto candidate_rows = candidates->Rows();
    for (idx_t offset = 0; offset < candidate_count;
         offset += STANDARD_VECTOR_SIZE) {
      const auto count =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, candidate_count - offset);
      Vector candidate_vector(LogicalType::POINTER,
                              data_ptr_cast(candidate_rows + offset), count);
      RankRows(rank, ranked, data_collection, candidate_vector, count);
    }
  } else {
    data_collection.InitializeScan(
      scan_state, std::vector<column_t>(),
      TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
    auto& locations = scan_state.chunk_state.row_locations;
    idx_t row_offset = 0;
    while (data_collection.Scan(scan_state, location_chunk)) {
      const auto count = location_chunk.size();
      auto alive_count = count;
      std::reference_wrapper<Vector> rows = locations;
      if (partition.combined_in_place) {
        alive_count = GroupedAggregateHashTable::SelectAlive(
          partition.alive, row_offset,
          FlatVector::GetData<data_ptr_t>(locations), count,
          FlatVector::GetDataMutable<data_ptr_t>(alive_row_locations));
        rows = alive_row_locations;
      }
      row_offset += count;
      if (alive_count == 0) {
        continue;
      }
      gstate.scanned_rows.fetch_add(alive_count, std::memory_order_relaxed);
      RankRows(rank, ranked, data_collection, rows.get(), alive_count);
    }
  }
  ranked.Finish(rank, source.rows);
  if (auto pruning = sink.Pruning()) {
    PublishFloor(*pruning);
  }
}

void RadixHTLocalSourceState::ScanRanked(RadixHTGlobalSinkState& sink,
                                         RadixHTGlobalSourceState& gstate,
                                         AggregatePartition& partition,
                                         DataChunk& chunk) {
  auto& source = *rank_source;
  auto& data_collection = *partition.data;
  const auto count =
    std::min<idx_t>(STANDARD_VECTOR_SIZE, source.rows.size() - source.emitted);
  if (count == 0) {
    D_ASSERT(sink.scan_pin_properties ==
             TupleDataPinProperties::DESTROY_AFTER_DONE);
    scan_state.Reset();
    if (layout.HasDestructor()) {
      GroupedAggregateHashTable::DestroyStates(
        row_state, data_collection, 0, 0,
        partition.combined_in_place ? &partition.alive : nullptr);
    }
    EndScan(sink, gstate, partition);
    return;
  }
  Vector ranked_rows(LogicalType::POINTER,
                     data_ptr_cast(source.rows.data() + source.emitted), count);
  source.emitted += count;
  scan_chunk.Reset();
  data_collection.Gather(ranked_rows, *FlatVector::IncrementalSelectionVector(),
                         count, gstate.column_ids, scan_chunk,
                         *FlatVector::IncrementalSelectionVector(),
                         alive_cast_vectors);
  scan_chunk.SetChildCardinality(count);
  RowOperations::FinalizeStates(row_state, layout, ranked_rows, scan_chunk,
                                gstate.column_ids.size());
  sink.radix_ht.PopulateOutput(scan_chunk, chunk);
}

bool RadixHTLocalSourceState::TaskFinished() {
  switch (task) {
    case RadixHTSourceTaskType::FINALIZE:
      return true;
    case RadixHTSourceTaskType::SCAN:
      return scan_status == RadixHTScanStatus::DONE;
    default:
      D_ASSERT(task == RadixHTSourceTaskType::NO_TASK);
      return true;
  }
}

SourceResultType RadixPartitionedHashTable::GetData(
  ExecutionContext& context, DataChunk& chunk, GlobalSinkState& sink_p,
  OperatorSourceInput& input) const {
  auto& sink = downCast<RadixHTGlobalSinkState>(sink_p);
  D_ASSERT(sink.finalized);

  auto& gstate = downCast<RadixHTGlobalSourceState>(input.global_state);
  auto& lstate = downCast<RadixHTLocalSourceState>(input.local_state);
  D_ASSERT(
    sink.scan_pin_properties == TupleDataPinProperties::UNPIN_AFTER_DONE ||
    sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE);

  if (gstate.finished) {
    return SourceResultType::FINISHED;
  }

  if (sink.count_before_combining == 0) {
    if (grouping_set.empty()) {
      // Special case hack to sort out aggregating from empty intermediates for
      // aggregations without groups
      D_ASSERT(chunk.ColumnCount() == null_groups.size() +
                                        op.aggregates.size() +
                                        op.grouping_functions.size());
      // For each column in the aggregates, set to initial state
      chunk.SetChildCardinality(1);
      for (auto null_group : null_groups) {
        ConstantVector::SetNull(chunk.data[null_group], count_t(1));
      }
      ArenaAllocator allocator(BufferAllocator::Get(context.client));
      for (idx_t i = 0; i < op.aggregates.size(); i++) {
        D_ASSERT(op.aggregates[i]->GetExpressionClass() ==
                 ExpressionClass::BOUND_AGGREGATE);
        auto& aggr = downCast<BoundAggregateExpression>(*op.aggregates[i]);
        AggregateStateInput state_input(aggr.Function(), aggr.BindInfo().get());
        auto aggr_state = std::make_unique_for_overwrite<data_t[]>(
          aggr.Function().GetStateSizeCallback()(state_input));
        data_ptr_t state_ptr = aggr_state.get();
        aggr.Function().GetStateInitCallback()(state_input, &state_ptr, 1);

        AggregateFinalizeInputData aggr_input_data(aggr, allocator);
        Vector state_vector(
          Value::POINTER(CastPointerToValue(aggr_state.get())), count_t(1));
        auto& agg_result = chunk.data[null_groups.size() + i];
        aggr.Function().GetStateFinalizeCallback()(
          state_vector, aggr_input_data, agg_result, 1, 0);
        FlatVector::SetSize(agg_result, count_t(1));
        if (aggr.Function().HasStateDestructorCallback()) {
          aggr.Function().GetStateDestructorCallback()(state_vector,
                                                       aggr_input_data, 1);
        }
      }
      // Place the grouping values (all the groups of the grouping_set condensed
      // into a single value) Behind the null groups + aggregates
      for (idx_t i = 0; i < op.grouping_functions.size(); i++) {
        chunk.data[null_groups.size() + op.aggregates.size() + i].Reference(
          grouping_values[i], count_t(1));
      }
    }
    gstate.finished = true;
    return SourceResultType::FINISHED;
  }

  while (!gstate.finished && chunk.size() == 0) {
    if (lstate.TaskFinished()) {
      const auto res = gstate.AssignTask(sink, lstate, input.interrupt_state);
      if (res != SourceResultType::HAVE_MORE_OUTPUT) {
        D_ASSERT(res == SourceResultType::FINISHED ||
                 res == SourceResultType::BLOCKED);
        return res;
      }
    }
    lstate.ExecuteTask(sink, gstate, chunk);
  }

  if (chunk.size() != 0) {
    return SourceResultType::HAVE_MORE_OUTPUT;
  } else {
    return SourceResultType::FINISHED;
  }
}

ProgressData RadixPartitionedHashTable::GetProgress(
  ClientContext&, GlobalSinkState& sink_p, GlobalSourceState& gstate_p) const {
  auto& sink = downCast<RadixHTGlobalSinkState>(sink_p);
  auto& gstate = downCast<RadixHTGlobalSourceState>(gstate_p);

  // Get partition combine progress, weigh it 2x
  ProgressData progress;
  for (auto& partition : sink.partitions) {
    progress.done += 2.0 * partition->GetCombineProgress();
  }

  // Get scan progress in partitions, weigh it 1x - weigh the partitions whose
  // scan started by the scanned rows
  const auto partition_count = static_cast<double>(sink.partitions.size());
  const auto started_partitions = static_cast<double>(
    gstate.started_partitions.load(std::memory_order_relaxed));
  const auto started_rows = gstate.started_rows.load(std::memory_order_relaxed);
  const auto scanned_rows = gstate.scanned_rows.load(std::memory_order_relaxed);
  double scanned_partitions = started_partitions;
  if (started_rows > 0) {
    scanned_partitions *=
      static_cast<double>(std::min(scanned_rows, started_rows)) /
      static_cast<double>(started_rows);
  }
  auto scan_progress = gstate.scan_progress.Update(
    ProgressData{scanned_partitions, std::max(1.0, partition_count), false});
  progress.done += 1.0 * scan_progress.done;

  // Divide by 3x for the weights, and the number of partitions to get a value
  // between 0 and 1 again
  progress.total += 3.0 * partition_count;

  return progress;
}

}  // namespace duckdb
