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

#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <bit>
#include <functional>
#include <limits>
#include <optional>
#include <ranges>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/debug/verification_mode.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/six_trace.hpp"
#include "iresearch/utils/sort/pairwise_merge.hpp"
#include "iresearch/utils/system/cpu_groups.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/different_hashes.hpp"
#include "server/execution/aggregate/group_limits.hpp"
#include "server/execution/aggregate/group_pruning.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/ht_entry.hpp"
#include "server/execution/aggregate/pruned_merge.hpp"
#include "server/execution/aggregate/state_spilling.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/collection/tuple_data_iterator.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/sort/top_n_rows.hpp"

namespace duckdb {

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
    : data(std::move(data_p)) {}

  AggregatePartitionState state{AggregatePartitionState::READY_TO_FINALIZE};
  bool combined_in_place = false;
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

enum class LimitUse : uint8_t {
  UNDECIDED,
  CUTS_GROUPS,
};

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
  void RaiseRadixBits(idx_t width);
  bool SetRadixBitsToExternal();
  idx_t GetRadixBits() const;
  idx_t MaximumSinkRadixBits(idx_t width) const;
  bool GrowsTables() const;
  idx_t FirstCapacity(idx_t first_rows) const;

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

 public:
  //! Maximum Sink radix bits (independent of threads)
  static constexpr idx_t MAXIMUM_FINAL_SINK_RADIX_BITS = 8;
  static constexpr idx_t MAXIMUM_FINALIZE_SLICE_BITS = 8;

 private:
  //! Current thread-global sink radix bits
  std::atomic<idx_t> sink_radix_bits;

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

  bool DropsMost(const idx_t groups, const idx_t partitions) const {
    static constexpr idx_t LEAST_PER_KEPT_GROUP = 4;
    return groups > limit &&
           (finishes_slowly ||
            groups * partitions / LEAST_PER_KEPT_GROUP > limit);
  }

  idx_t limit;
  bool finishes_slowly;
  std::vector<Column> columns;
  std::vector<column_t> group_columns;
  irs::KeyedRows keyed_rows;
  SortKeyBoundary boundary;
  irs::KnownRows known;
};

static std::vector<LogicalType> GroupRankTypes(
  const RadixPartitionedHashTable& radix_ht,
  const std::vector<idx_t>& columns) {
  const auto group_count = radix_ht.op.GroupCount();
  std::vector<LogicalType> types;
  types.reserve(columns.size());
  for (const auto column : columns) {
    types.push_back(
      column < group_count
        ? radix_ht.group_types[column]
        : radix_ht.op.aggregate_return_types[column - group_count]);
  }
  return types;
}

GroupRank::GroupRank(const RadixPartitionedHashTable& radix_ht,
                     const GroupLimit& group_limit)
  : limit(group_limit.limit.GetIndex()),
    finishes_slowly(radix_ht.op.KeepsValues()),
    keyed_rows(irs::PointersByKeys(
      GroupRankTypes(radix_ht, group_limit.columns), group_limit.order)),
    boundary(keyed_rows.OrderTypes()[0], group_limit.order[0], nullptr),
    known(limit, boundary) {
  const auto group_count = radix_ht.op.GroupCount();
  columns.reserve(group_limit.columns.size());
  for (const auto column : group_limit.columns) {
    if (column < group_count) {
      columns.push_back({false, group_columns.size()});
      group_columns.push_back(column);
    } else {
      columns.push_back({true, column - group_count});
    }
  }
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
    nulls_first = rank->keyed_rows.OrderModifiers()[0].null_type ==
                  OrderByNullType::NULLS_FIRST;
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
  if (!value || (rank && !value->Ranks(
                           rank->keyed_rows.OrderModifiers()[0].order_type))) {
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
  RadixHTSinkData(std::unique_ptr<PartitionedTupleData> data_p,
                  const idx_t table_count, const bool keep_spare_data_p)
    : data(std::move(data_p)), keep_spare_data(keep_spare_data_p) {
    for (const auto& partition : data->GetPartitions()) {
      table_counts.push_back(partition->Count() == 0 ? 0 : table_count);
    }
  }
  ~RadixHTSinkData() {
    if (data) {
      GroupedAggregateHashTable::DestroyStates(*data);
    }
  }

  void Combine(RadixHTSinkData& other) {
    data->Combine(*other.data);
    absl::c_transform(table_counts, other.table_counts, table_counts.begin(),
                      std::plus{});
    if (keep_spare_data) {
      spare_data.append_range(std::views::as_rvalue(other.spare_data));
      spare_data.push_back(std::move(other.data));
    }
  }

  std::unique_ptr<PartitionedTupleData> data;
  const bool keep_spare_data;
  std::vector<idx_t> table_counts;
  std::vector<std::unique_ptr<PartitionedTupleData>> spare_data;
};

class RadixHTGlobalSinkState : public GlobalSinkState {
 public:
  RadixHTGlobalSinkState(ClientContext& context,
                         const RadixPartitionedHashTable& radix_ht,
                         const AggregateInput& input);

  //! Destroys aggregate states (if multi-scan)
  ~RadixHTGlobalSinkState() override;
  void Destroy();

 public:
  idx_t GetThreadLimit() const {
    return temporary_memory_state->GetReservation() / number_of_threads / 10 *
           8;
  }
  bool IsOverLimit(const idx_t thread_bytes) const {
    const auto share = GetThreadLimit();
    return thread_bytes > share &&
           (external || held_bytes.load(std::memory_order_relaxed) >
                          share * number_of_threads);
  }
  bool HasFewThreads() const {
    static constexpr idx_t MANY_THREADS = 8;
    return number_of_threads < MANY_THREADS;
  }
  bool ThreadsShareCores() const {
    return irs::CpuGroups::OfProcess().ShareCores(number_of_threads);
  }
  idx_t SureCacheBytes() const {
    const auto bytes =
      irs::CpuGroups::OfProcess().LeastCacheBytesPerThread(number_of_threads);
    return LossyNumericCast<idx_t>(static_cast<double>(bytes) / tables_of_row);
  }
  bool GrowingPays(double table_bytes, double row_bytes,
                   double saved_part) const;
  void CreateFirstGroups();
  void StartLimit();
  void JudgeLimit(double estimated_groups, double rows_of_thread,
                  bool gets_rows_in_order);
  void JudgeBeyond(double groups, double rows);
  bool CutsGroups() const {
    return (first_groups && first_groups->IsFinal()) ||
           (group_bound && group_bound->boundary.Key().HasValue());
  }
  idx_t MinimumReservation() const;
  void SizeForThreads(ClientContext& context_p, idx_t thread_count);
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

  idx_t number_of_threads;
  idx_t partition_threads;
  //! Memory limit (from BufferManager)
  const idx_t memory_limit;
  //! Block size (from BufferManager)
  const idx_t block_alloc_size;
  //! If any thread has called combine
  std::atomic<bool> any_combined;
  std::atomic<bool> has_null_group{false};
  //! Whether we've called Finalize
  bool finalized{false};
  //! Whether we are doing an external aggregation
  std::atomic<bool> external;
  std::atomic<idx_t> held_bytes{0};

  //! The radix HT
  const RadixPartitionedHashTable& radix_ht;
  const double input_rows;
  const double likely_rows;
  const double tables_of_row;
  //! The spill metadata of the aggregate layout, set if the states can spill
  std::unique_ptr<AggregateStateSpillPlan> spill_plan;
  //! Config for partitioning
  RadixHTConfig config;

  //! Uncombined partitioned data that will be put into the AggregatePartitions
  std::unique_ptr<PartitionedTupleData> uncombined_data;
  //! Synchronizes the transition to exported-only aggregation with concurrent
  //! combines
  SpillPhase spill_phase ABSL_GUARDED_BY(lock);
  //! Uncombined exported data, aligned one-to-one with the partitions of
  //! uncombined_data
  std::vector<std::unique_ptr<ColumnDataCollection>> uncombined_exported_data;
  irs::OrderedMerge<RadixHTSinkData> sink_data;
  std::vector<std::unique_ptr<PartitionedTupleData>> spare_data
    ABSL_GUARDED_BY(lock);
  bool keep_spare_data = false;
  //! Allocators used during the Sink/Finalize
  std::vector<std::shared_ptr<ArenaAllocator>> stored_allocators;
  idx_t stored_allocators_size{0};

  //! Partitions that are finalized during GetData
  std::vector<std::unique_ptr<AggregatePartition>> partitions;
  //! For keeping track of progress
  std::atomic<idx_t> finalize_done;

  //! Total count before combining
  idx_t count_before_combining{0};
  std::atomic<idx_t> sink_rows = 0;
  //! Maximum partition size if all unique
  idx_t max_partition_size{0};

  std::unique_ptr<irs::CountedGroups> found_groups;
  std::unique_ptr<irs::SharedGroups> first_groups;
  std::shared_ptr<irs::GroupBound> group_bound;
  std::atomic<LimitUse> limit_use{LimitUse::CUTS_GROUPS};
  std::atomic<idx_t> judgement{1};
  std::atomic<idx_t> judged_groups{0};
  std::atomic<idx_t> judged_rows{0};
  std::atomic<idx_t> sinking_threads{0};
  double inverse_estimates ABSL_GUARDED_BY(lock) = 0;
  idx_t estimate_count ABSL_GUARDED_BY(lock) = 0;
  idx_t estimates_in_order ABSL_GUARDED_BY(lock) = 0;
  std::unique_ptr<GroupRank> rank;
  std::unique_ptr<GroupPruning> pruning;
  bool lookups_may_rest = false;
  bool asks_source = false;
  bool may_share = false;
  ABSL_CACHELINE_ALIGNED std::atomic<idx_t> stored_rows{0};
};

struct SixWay {
  bool is_off = false;
  bool is_full = false;
  bool asks_all = false;
  bool checks_groups = true;
  bool in_bytes = false;
  bool stops = false;
  bool first_table = false;
  bool follows = false;
  bool one_question = false;
  bool expects = false;
  bool general = false;
  bool is_alone = false;
  double tables = 3;
  idx_t steps = 8;
};

static const SixWay& Way() {
  static const auto way = [] {
    SixWay result;
    const auto guess = six::guess;
    result.is_off = guess == "off";
    result.is_full = guess.starts_with("full");
    const auto in_bytes = guess.starts_with("bytes");
    if (guess.starts_with("early") || in_bytes || result.is_full) {
      result.tables =
        std::atof(guess.data() + (result.is_full ? 4 : 5));
      result.in_bytes = in_bytes;
      if (const auto at = guess.find('/'); at != std::string_view::npos) {
        result.steps = std::atoi(guess.data() + at + 1);
        const auto tail = guess.substr(at);
        result.asks_all = tail.find('a') != std::string_view::npos;
        result.checks_groups = tail.find('n') == std::string_view::npos;
        result.is_alone = tail.find('o') != std::string_view::npos;
        result.stops = tail.find('s') != std::string_view::npos;
        result.first_table = tail.find('t') != std::string_view::npos;
        result.follows = tail.find('w') != std::string_view::npos;
        result.one_question = tail.find('k') != std::string_view::npos;
        result.expects = tail.find('e') != std::string_view::npos;
        result.general = tail.find('g') != std::string_view::npos;
      }
    }
    return result;
  }();
  return way;
}

static bool StoresSmallRows(const RadixPartitionedHashTable& radix_ht) {
  static constexpr idx_t MOST_ROW_WIDTH = 2 * ABSL_CACHELINE_SIZE;
  const auto& layout = radix_ht.GetLayout();
  return layout.AllConstant() && layout.GetRowWidth() <= MOST_ROW_WIDTH &&
         !radix_ht.op.KeepsValues();
}

RadixHTGlobalSinkState::RadixHTGlobalSinkState(
  ClientContext& context_p, const RadixPartitionedHashTable& radix_ht_p,
  const AggregateInput& input)
  : context(context_p),
    temporary_memory_state(
      TemporaryMemoryManager::Get(context).Register(context)),
    number_of_threads(TaskScheduler::QueryThreads(context)),
    partition_threads(number_of_threads),
    memory_limit(
      BufferManager::GetBufferManager(context).GetOperatorMemoryLimit()),
    block_alloc_size(
      BufferManager::GetBufferManager(context).GetBlockAllocSize()),
    any_combined(false),
    external(false),
    radix_ht(radix_ht_p),
    input_rows(static_cast<double>(input.rows)),
    likely_rows(input.LikelyRows()),
    tables_of_row(static_cast<double>(input.tables)),
    spill_plan(
      AggregateStateSpilling::TryCreateSpillPlan(radix_ht.GetLayout())),
    config(*this),
    finalize_done(0) {
  spill_phase = SpillPhase::NATIVE_ALLOWED;
  stored_allocators.reserve(number_of_threads);
  if (radix_ht.grouping_set.size() == radix_ht.op.GroupCount()) {
    const auto& group_limit = radix_ht.op.group_limit;
    CreateFirstGroups();
    rank = GroupRank::TryCreate(radix_ht);
    if (group_limit.LeadsByGroup(radix_ht.op.GroupCount())) {
      group_bound = std::make_shared<irs::GroupBound>(
        BufferAllocator::Get(context), radix_ht.group_types, group_limit);
    }
    pruning = TryCreatePruning(radix_ht, rank.get());
  }
  lookups_may_rest = !pruning && !radix_ht.op.group_limit.limit.IsValid() &&
                     StoresSmallRows(radix_ht);
  const auto& limited = radix_ht.op.group_limit;
  const auto has_limit = limited.limit.IsValid();
  const auto asks_without_limit =
    !has_limit &&
    (Way().asks_all || Way().one_question || likely_rows != input_rows);
  const auto asks_with_order = has_limit && !limited.TakesFirstGroups() &&
                               (Way().expects || Way().general);
  asks_source = !Way().is_off && (asks_without_limit || asks_with_order);
  may_share = likely_rows != input_rows && !limited.limit.IsValid() &&
              number_of_threads > 16;
  StartLimit();

  minimum_reservation = MinimumReservation();
  temporary_memory_state->SetMinimumReservation(minimum_reservation);
  temporary_memory_state->SetRemainingSizeAndUpdateReservation(
    context, minimum_reservation);
}

void RadixHTGlobalSinkState::CreateFirstGroups() {
  const auto& group_limit = radix_ht.op.group_limit;
  if (!group_limit.TakesFirstGroups()) {
    return;
  }
  auto& allocator = BufferAllocator::Get(context);
  const auto limit = group_limit.limit.GetIndex();
  if (radix_ht.op.StopsAtLimit()) {
    found_groups = std::make_unique<irs::CountedGroups>(allocator, limit);
  } else {
    first_groups =
      std::make_unique<irs::SharedGroups>(allocator, limit, number_of_threads);
  }
}

void RadixHTGlobalSinkState::StartLimit() {
  static constexpr idx_t TABLE_PARTS = 4;
  static constexpr idx_t JUDGED_GROUPS_OF_GROWING_TABLE = 32768;
  {
    const absl::MutexLock guard{lock};
    inverse_estimates = 0;
    estimate_count = 0;
    estimates_in_order = 0;
  }
  limit_use = LimitUse::CUTS_GROUPS;
  judged_rows = DConstants::INVALID_INDEX;
  sinking_threads = 0;
  if (!first_groups && !group_bound) {
    return;
  }
  const auto& group_limit = radix_ht.op.group_limit;
  const auto limit = group_limit.limit.GetIndex();
  const auto full_table =
    GroupedAggregateHashTable::ResizeThreshold(config.sink_capacity);
  if (config.GrowsTables()) {
    if (group_bound && group_limit.MayTakeFirstGroups() &&
        limit >= full_table) {
      judged_groups = JUDGED_GROUPS_OF_GROWING_TABLE;
      limit_use = LimitUse::UNDECIDED;
    }
  } else if (limit >= number_of_threads * full_table / TABLE_PARTS) {
    judged_groups = std::min(limit / number_of_threads,
                             full_table - 2 * STANDARD_VECTOR_SIZE);
    limit_use = LimitUse::UNDECIDED;
  }
}

void RadixHTGlobalSinkState::SizeForThreads(ClientContext& context_p,
                                            idx_t thread_count) {
  number_of_threads = thread_count;
  config.Reset();
  minimum_reservation = MinimumReservation();
  temporary_memory_state->SetMinimumReservation(minimum_reservation);
  temporary_memory_state->SetRemainingSizeAndUpdateReservation(
    context_p, minimum_reservation);
}

idx_t RadixHTGlobalSinkState::MinimumReservation() const {
  idx_t ht_count =
    LossyNumericCast<idx_t>(static_cast<double>(config.sink_capacity) /
                            GroupedAggregateHashTable::LOAD_FACTOR);
  auto num_partitions = RadixPartitioning::NumberOfPartitions(
    config.MaximumSinkRadixBits(config.row_width));
  auto count_per_partition = ht_count / num_partitions;
  auto blocks_per_partition =
    radix_ht.GetLayout().BlocksFor(count_per_partition, block_alloc_size);
  if (!radix_ht.GetLayout().AllConstant()) {
    blocks_per_partition += 1;
  }
  auto ht_size = num_partitions * blocks_per_partition * block_alloc_size +
                 config.sink_capacity * sizeof(ht_entry_t);
  return number_of_threads * ht_size;
}

std::unique_ptr<PartitionedTupleData> RadixHTGlobalSinkState::TakeSpareData(
  idx_t radix_bits) {
  if (!keep_spare_data) {
    return nullptr;
  }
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
  keep_spare_data = true;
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
    sink_radix_bits(InitialSinkRadixBits()) {}

void RadixHTConfig::Reset() {
  sink_capacity = SinkCapacity();
  sink_radix_bits = InitialSinkRadixBits();
}

void RadixHTConfig::RaiseRadixBits(const idx_t width) {
  SetRadixBitsInternal(MaximumSinkRadixBits(width), false);
}

bool RadixHTConfig::SetRadixBitsToExternal() {
  SetRadixBitsInternal(ExternalRadixBits(true), true);
  return sink.external;
}

idx_t RadixHTConfig::GetRadixBits() const { return sink_radix_bits; }

void RadixHTConfig::SetRadixBitsInternal(const idx_t radix_bits_p,
                                         bool external) {
  const auto may_grow = [&] {
    return sink_radix_bits < radix_bits_p && !sink.any_combined;
  };
  if (!external && !may_grow()) {
    return;
  }

  const absl::MutexLock guard{sink.lock};
  const bool grows = may_grow();
  if (grows) {
    if (external) {
      const auto partition_multiplier =
        RadixPartitioning::NumberOfPartitions(radix_bits_p) /
        RadixPartitioning::NumberOfPartitions(sink_radix_bits);
      sink.minimum_reservation =
        sink.minimum_reservation * partition_multiplier;
    }
    sink_radix_bits = radix_bits_p;
  }
  if (external && (grows || sink_radix_bits != 0)) {
    sink.external = true;
  }
}

idx_t RadixHTConfig::InitialSinkRadixBits() const {
  static constexpr idx_t ROWS_PER_LIMITED_PARTITION = 16384;
  const auto bits = std::min(RadixPartitioning::RadixBitsOfPowerOfTwo(
                               std::bit_ceil(sink.partition_threads)),
                             MAXIMUM_INITIAL_SINK_RADIX_BITS);
  const auto& group_limit = sink.radix_ht.op.group_limit;
  if (!group_limit.TakesFirstGroups() ||
      sink.radix_ht.GetLayout().HasDestructor() || sink.spill_plan) {
    return bits;
  }
  const auto most_rows = group_limit.limit.GetIndex() * sink.number_of_threads;
  return std::min<idx_t>(
    bits, std::bit_width(most_rows / ROWS_PER_LIMITED_PARTITION));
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

bool RadixHTConfig::GrowsTables() const {
  const auto& op = sink.radix_ht.op;
  return sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD ||
         (op.StopsAtLimit() &&
          op.group_limit.limit.GetIndex() <= STANDARD_VECTOR_SIZE);
}

idx_t RadixHTConfig::SinkCapacity() const {
  const idx_t capacity =
    sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD ? 262144 : 32768;
  const auto& group_limit = sink.radix_ht.op.group_limit;
  if (!group_limit.TakesFirstGroups()) {
    return capacity;
  }
  if (GrowsTables() && sink.radix_ht.op.StopsAtLimit()) {
    return GroupedAggregateHashTable::InitialCapacity();
  }
  const auto most_groups = irs::SharedGroups::MostGroups(
    group_limit.limit.GetIndex(), sink.number_of_threads);
  return std::min(capacity, GroupedAggregateHashTable::GetCapacityForCount(
                              most_groups + 3 * STANDARD_VECTOR_SIZE));
}

idx_t RadixHTConfig::FirstCapacity(const idx_t first_rows) const {
  const auto expects_one_chunk = first_rows < STANDARD_VECTOR_SIZE &&
                                 sink.likely_rows <= STANDARD_VECTOR_SIZE;
  return expects_one_chunk
           ? std::min(sink_capacity,
                      GroupedAggregateHashTable::InitialCapacity())
           : sink_capacity;
}

struct LookupRest {
  idx_t length = 1;
  idx_t tables_left = 0;
};

class RadixHTLocalSinkState : public LocalSinkState, public BoundKeeper {
 public:
  RadixHTLocalSinkState(ClientContext& context,
                        const RadixPartitionedHashTable& radix_ht);
  ~RadixHTLocalSinkState() override;
  void Tighten() override;
  void ResetForReuse(const RadixPartitionedHashTable& radix_ht,
                     RadixHTGlobalSinkState& gstate);
  void CreateTable(ClientContext& context,
                   const RadixPartitionedHashTable& radix_ht,
                   RadixHTGlobalSinkState& gstate, idx_t first_rows);
  void StartTable(RadixHTGlobalSinkState& gstate);
  void AbandonTable();
  void DestroyData();
  bool DropNulls(DataChunk& groups);
  double OfferedRows() const {
    return static_cast<double>(first_groups ? first_groups->OfferedRows()
                                            : ht->GetSinkCount());
  }
  irs::DistinctSeen SeenInTable() const {
    return {static_cast<double>(ht->Count()),
            static_cast<double>(ht->GetSinkCount()) - sunk_before};
  }

 public:
  //! Thread-local HT that is re-used after abandoning
  std::unique_ptr<GroupedAggregateHashTable> ht;
  //! Chunk with group columns
  DataChunk group_chunk;
  SelectionVector valid_sel;

  //! After seeing this many tuples, we decide whether to adapt our strategy
  //! This also serves as the maximum HT sink capacity
  static constexpr idx_t ADAPTIVITY_THRESHOLD = 1048576;
  //! Whether we have decided to adapt our strategy
  bool adapted{false};
  bool may_grow = true;
  bool sampled = false;
  idx_t held_bytes = 0;
  idx_t stored_rows = 0;
  mutable std::shared_ptr<GlobalSourceState> six_source;
  idx_t last_bytes = 0;
  idx_t next_check_bytes = 0;
  idx_t table_count = 1;
  irs::DistinctLooks looks;
  double sunk_before = 0;
  double offered_before = 0;
  idx_t looked_up_before = 0;
  LookupRest lookup_rest;
  idx_t rested_rows = 0;
  idx_t expected_groups = 0;
  double planned_groups = 0;
  idx_t least_capacity = 0;
  idx_t grown_capacity = 0;
  double new_part_before_growth = 0;
  idx_t last_judgement = 0;
  idx_t judged_groups = 0;
  idx_t roomy_groups = 0;
  //! Sink capacity for this thread
  idx_t local_sink_capacity{DConstants::INVALID_INDEX};

  //! Data that is abandoned ends up here (only if we're doing external
  //! aggregation)
  std::unique_ptr<PartitionedTupleData> abandoned_data;
  //! Exported abandoned aggregate states, aligned one-to-one with the
  //! partitions of abandoned_data
  std::vector<std::unique_ptr<ColumnDataCollection>> abandoned_exported_data;

  std::unique_ptr<irs::FoundGroups> found_groups;
  std::unique_ptr<irs::FirstGroups> first_groups;
  std::unique_ptr<irs::GroupsInBound> groups_in_bound;
  std::unique_ptr<irs::BoundedGroups> bounded_groups;
};

RadixHTLocalSinkState::RadixHTLocalSinkState(
  ClientContext&, const RadixPartitionedHashTable& radix_ht) {
  // If there are no groups we create a fake group so everything has the same
  // group
  group_chunk.InitializeEmpty(radix_ht.group_types);
  if (radix_ht.grouping_set.empty()) {
    group_chunk.data[0].Reference(Value::TINYINT(42),
                                  count_t(STANDARD_VECTOR_SIZE));
  }
}

RadixHTLocalSinkState::~RadixHTLocalSinkState() { DestroyData(); }

void RadixHTLocalSinkState::Tighten() {
  if (bounded_groups) {
    bounded_groups->Tighten(*ht);
  }
}

void RadixHTLocalSinkState::DestroyData() {
  if (abandoned_data) {
    GroupedAggregateHashTable::DestroyStates(*abandoned_data);
    abandoned_data.reset();
  }
}

bool RadixHTLocalSinkState::DropNulls(DataChunk& groups) {
  UnifiedVectorFormat keys;
  groups.data[0].ToUnifiedFormat(keys);
  if (keys.validity.CannotHaveNull()) {
    return false;
  }
  if (!valid_sel.IsSet()) {
    valid_sel.Initialize(STANDARD_VECTOR_SIZE);
  }
  const auto count = groups.size();
  const auto valid_count = keys.SelectValid(
    *FlatVector::IncrementalSelectionVector(), count, valid_sel);
  if (valid_count != count) {
    groups.Slice(valid_sel, valid_count);
  }
  return valid_count != count;
}

void RadixHTLocalSinkState::AbandonTable() {
  table_count++;
  if (bounded_groups) {
    bounded_groups->ForgetTable(*ht);
  }
  ht->Abandon(std::max(ht->Capacity(), least_capacity));
  looks = {};
  sunk_before = static_cast<double>(ht->GetSinkCount());
  offered_before = OfferedRows();
  looked_up_before = ht->GetLookupCount();
}

void RadixHTLocalSinkState::ResetForReuse(
  const RadixPartitionedHashTable& radix_ht, RadixHTGlobalSinkState& gstate) {
  group_chunk.Reset();
  if (radix_ht.grouping_set.empty()) {
    group_chunk.data[0].Reference(Value::TINYINT(42),
                                  count_t(STANDARD_VECTOR_SIZE));
  }
  DestroyData();
  abandoned_exported_data.clear();
  found_groups.reset();
  first_groups.reset();
  groups_in_bound.reset();
  bounded_groups.reset();
  sampled = false;
  held_bytes = 0;
  six_source.reset();
  stored_rows = 0;
  last_bytes = 0;
  next_check_bytes = 0;
  table_count = 1;
  looks = {};
  sunk_before = 0;
  offered_before = 0;
  looked_up_before = 0;
  lookup_rest = {};
  rested_rows = 0;
  expected_groups = 0;
  last_judgement = 0;
  judged_groups = 0;
  if (!ht) {
    adapted = false;
    local_sink_capacity = DConstants::INVALID_INDEX;
    return;
  }

  ht->ResetForNewIteration(gstate.config.GetRadixBits());
  StartTable(gstate);
}

void RadixHTLocalSinkState::CreateTable(
  ClientContext& context, const RadixPartitionedHashTable& radix_ht,
  RadixHTGlobalSinkState& gstate, const idx_t first_rows) {
  const six::Scope scope{"table",
                         static_cast<int64_t>(gstate.config.sink_capacity)};
  six::may_share = gstate.may_share;
  ht = radix_ht.CreateHT(context, gstate.config.FirstCapacity(first_rows),
                         gstate.config.GetRadixBits());
  ht->GrowsTo(gstate.config.sink_capacity);
  StartTable(gstate);
}

void RadixHTLocalSinkState::StartTable(RadixHTGlobalSinkState& gstate) {
  gstate.sinking_threads.fetch_add(1, std::memory_order_relaxed);
  local_sink_capacity = std::max(gstate.config.sink_capacity, ht->Capacity());
  planned_groups = 0;
  least_capacity = local_sink_capacity;
  roomy_groups = 0;
  may_grow = true;
  grown_capacity = 0;
  new_part_before_growth = 0;
  adapted = gstate.config.GrowsTables();
  ht->KeepLookups(adapted);
  if (!adapted) {
    // Not using grow strategy, so we enable the HLL to potentially adapt later
    ht->EnableHLL(true);
  }
}

std::unique_ptr<GlobalSinkState> RadixPartitionedHashTable::GetGlobalSinkState(
  ClientContext& context, const AggregateInput& input) const {
  return std::make_unique<RadixHTGlobalSinkState>(context, *this, input);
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
  gstate.partition_threads = thread_count;
  gstate.SizeForThreads(context, thread_count);
  gstate.finalized = false;
  gstate.external = false;
  gstate.held_bytes = 0;
  gstate.stored_rows = 0;
  gstate.any_combined = false;
  gstate.uncombined_exported_data.clear();
  {
    const absl::MutexLock guard{gstate.lock};
    gstate.spill_phase = SpillPhase::NATIVE_ALLOWED;
    gstate.RecycleData();
  }
  gstate.stored_allocators.clear();
  gstate.stored_allocators_size = 0;
  gstate.finalize_done = 0;
  gstate.count_before_combining = 0;
  gstate.has_null_group = false;
  gstate.sink_rows = 0;
  gstate.max_partition_size = 0;
  gstate.found_groups.reset();
  gstate.first_groups.reset();
  gstate.CreateFirstGroups();
  if (gstate.group_bound) {
    gstate.group_bound->Reset();
  }
  gstate.StartLimit();
  if (gstate.rank) {
    gstate.rank->boundary.Reset();
    gstate.rank->known.Reset();
  }
  if (gstate.pruning) {
    gstate.pruning->Reset();
  }
}

void RadixPartitionedHashTable::AdjustScheduledWorkers(
  ClientContext& context, GlobalSinkState& gstate_p,
  idx_t scheduled_workers) const {
  D_ASSERT(scheduled_workers > 0);
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  D_ASSERT(!gstate.any_combined && !gstate.uncombined_data && !gstate.external);
  if (!op.group_limit.limit.IsValid()) {
    gstate.SizeForThreads(context, scheduled_workers);
  }
}

void RadixPartitionedHashTable::ResetLocalSinkState(
  ExecutionContext& context, GlobalSinkState& gstate_p,
  LocalSinkState& lstate_p) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  auto& lstate = downCast<RadixHTLocalSinkState>(lstate_p);
  lstate.ResetForReuse(*this, gstate);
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

static bool MostlyUnique(const RadixHTGlobalSinkState& gstate,
                         const RadixHTLocalSinkState& lstate) {
  const auto& ht = *lstate.ht;
  const auto unique_count = std::min(
    ht.GetHLLUpperBound(), ht.GetMaterializedCount() - lstate.rested_rows);
  const auto keys = gstate.pruning ? ht.GetLookupCount() : ht.GetSinkCount();
  return MostlyUnique(gstate, unique_count, keys - lstate.rested_rows);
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
  const auto sink_count = ht.GetSinkCount();
  D_ASSERT(sink_count >= RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD);

  if (MostlyUnique(gstate, lstate)) {
    // Almost everything is unique, skip lookups, just append, defer
    // deduplication to GetData phase
    ht.SkipLookups();
    lstate.AbandonTable();
    return;
  }

  // Deduplicated count of a HT that hasn't grown (affected by HT size)
  const auto deduplicated_count =
    std::max(static_cast<double>(ht.GetMaterializedCount()),
             lstate.new_part_before_growth * static_cast<double>(sink_count));
  // Estimated unique count (unaffected by HT size)
  const auto hll_count =
    std::min(static_cast<double>(ht.GetHLLUpperBound()), deduplicated_count);
  if (deduplicated_count >
      CAPACITY_INCREASE_DEDUPLICATION_RATE_THRESHOLD * hll_count) {
    // We could be deduplicating a lot better, increase HT capacity
    D_ASSERT(std::has_single_bit(RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD));
    const auto new_capacity =
      std::min(GroupedAggregateHashTable::GetCapacityForCount(
                 LossyNumericCast<idx_t>(hll_count)),
               RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD);
    lstate.least_capacity = std::max(gstate.config.sink_capacity, new_capacity);
    if (lstate.least_capacity > ht.Capacity()) {
      lstate.local_sink_capacity = lstate.least_capacity;
      lstate.grown_capacity = 0;
      lstate.AbandonTable();
      ht.SkipLookups(false);
      lstate.lookup_rest = {};
    }
  }
}

static void AdaptLookups(const RadixHTGlobalSinkState& gstate,
                         RadixHTLocalSinkState& lstate) {
  static constexpr idx_t FIRST_LONG_REST = 16;
  auto& ht = *lstate.ht;
  auto& rest = lstate.lookup_rest;
  if (rest.tables_left != 0) {
    lstate.rested_rows += ht.Count();
    if (--rest.tables_left == 0) {
      ht.SkipLookups(false);
    }
    return;
  }
  const auto keys = ht.GetLookupCount() - lstate.looked_up_before;
  if (!MostlyUnique(gstate, ht.Count(), keys)) {
    rest = {};
    return;
  }
  if (ht.SkipsLookups()) {
    rest.length = FIRST_LONG_REST;
  } else if (rest.length != 1) {
    rest.length *= 2;
  }
  ht.SkipLookups();
  rest.tables_left = rest.length;
}

static idx_t EstimatesOfLimit(const idx_t threads, const double input_rows) {
  static constexpr idx_t THREADS_PER_ESTIMATE = 4;
  static constexpr idx_t MOST_ESTIMATES = 8;
  const auto row_groups =
    input_rows == 0 ? threads
                    : irs::math::DivCeil64(LossyNumericCast<idx_t>(input_rows),
                                           DEFAULT_ROW_GROUP_SIZE);
  return std::min<idx_t>(
    irs::math::DivCeil64(std::min(threads, row_groups), THREADS_PER_ESTIMATE),
    MOST_ESTIMATES);
}

void RadixHTGlobalSinkState::JudgeBeyond(const double groups,
                                         const double rows) {
  static constexpr double GROUPS_PER_EXPECTED = 2;
  const auto knows_rows = likely_rows == input_rows;
  judged_groups = LossyNumericCast<idx_t>(GROUPS_PER_EXPECTED * groups) +
                  STANDARD_VECTOR_SIZE;
  judged_rows = knows_rows ? DConstants::INVALID_INDEX
                           : LossyNumericCast<idx_t>(rows) / number_of_threads +
                               DEFAULT_ROW_GROUP_SIZE;
  ++judgement;
  limit_use = LimitUse::UNDECIDED;
}

void RadixHTGlobalSinkState::JudgeLimit(const double estimated_groups,
                                        const double rows_of_thread,
                                        const bool gets_rows_in_order) {
  static constexpr double MOST_PART_IN_ORDER = 2. / 3;
  static constexpr double ROWS_PER_SEEN = 2;
  const absl::MutexLock guard{lock};
  if (limit_use != LimitUse::UNDECIDED) {
    return;
  }
  inverse_estimates += 1 / estimated_groups;
  estimates_in_order += gets_rows_in_order;
  const auto threads = std::min<idx_t>(number_of_threads, sinking_threads);
  if (++estimate_count < EstimatesOfLimit(threads, input_rows)) {
    return;
  }
  const auto groups = static_cast<double>(estimate_count) / inverse_estimates;
  const auto rows =
    std::max(likely_rows, ROWS_PER_SEEN * rows_of_thread *
                            static_cast<double>(number_of_threads));
  const auto& group_limit = radix_ht.op.group_limit;
  const auto limit = group_limit.limit.GetIndex();
  const auto comes_in_order = 2 * estimates_in_order > estimate_count;
  const auto pays_in_order =
    config.GrowsTables() ||
    static_cast<double>(limit) <= MOST_PART_IN_ORDER * groups;
  const auto limiter =
    comes_in_order
      ? (pays_in_order ? irs::GroupLimiter::Bound : irs::GroupLimiter::None)
      : irs::CheapestLimiter(
          {.threads = number_of_threads,
           .threads_share_cores = ThreadsShareCores(),
           .threads_share_caches =
             irs::CpuGroups::OfProcess().ShareCaches(number_of_threads),
           .is_partitioned = true,
           .in_key_order = !group_limit.MayTakeFirstGroups(),
           .has_bound = group_bound != nullptr,
           .row_bytes = radix_ht.GetLayout().GetRowWidth(),
           .rare_part = 1,
           .rows_per_group = std::max(1., rows / groups),
           .part_of_groups = static_cast<double>(limit) / groups,
           .part_of_frequent_within_bound = 0,
           .part_of_lookups_missed =
             irs::SharedGroups::PartOfLookupsMissed(limit, number_of_threads),
           .saved_work = group_limit.SavedWork()});
  if (limiter == irs::GroupLimiter::None) {
    inverse_estimates = 0;
    estimate_count = 0;
    estimates_in_order = 0;
    JudgeBeyond(groups, rows);
    return;
  }
  if (limiter == irs::GroupLimiter::FirstGroups && !first_groups) {
    first_groups = std::make_unique<irs::SharedGroups>(
      BufferAllocator::Get(context), limit, number_of_threads);
  }
  limit_use = LimitUse::CUTS_GROUPS;
}

static double EstimateGroupsOfAll(const RadixHTGlobalSinkState& gstate,
                                  const RadixHTLocalSinkState& lstate) {
  static constexpr double MOST_LIMITS = 8;
  const auto seen = lstate.SeenInTable();
  const auto most =
    MOST_LIMITS *
    static_cast<double>(gstate.radix_ht.op.group_limit.limit.GetIndex());
  const auto groups = lstate.looks.RareValues(seen, most);
  const auto rows_seen =
    seen.draws * static_cast<double>(gstate.number_of_threads);
  return gstate.likely_rows > rows_seen
           ? std::min(groups, gstate.likely_rows * seen.distinct / seen.draws)
           : groups;
}

static void HelpJudgeLimit(ClientContext& context,
                           RadixHTGlobalSinkState& gstate,
                           RadixHTLocalSinkState& lstate) {
  lstate.last_judgement = gstate.judgement;
  lstate.judged_groups = lstate.ht->GetMaterializedCount();
  const auto gets_rows_in_order =
    gstate.group_bound && irs::ComeInOrder(BufferAllocator::Get(context),
                                           *gstate.group_bound, *lstate.ht);
  gstate.JudgeLimit(EstimateGroupsOfAll(gstate, lstate),
                    static_cast<double>(lstate.ht->GetSinkCount()),
                    gets_rows_in_order);
}

static bool IsJudgementDue(const RadixHTGlobalSinkState& gstate,
                           const RadixHTLocalSinkState& lstate) {
  const auto read = [](const std::atomic<idx_t>& value) {
    return value.load(std::memory_order_relaxed);
  };
  return lstate.looks.Compares() &&
         (lstate.ht->GetMaterializedCount() >=
            std::max(read(gstate.judged_groups), 2 * lstate.judged_groups) ||
          (lstate.last_judgement != read(gstate.judgement) &&
           lstate.ht->GetSinkCount() >= read(gstate.judged_rows)));
}

bool RadixHTGlobalSinkState::GrowingPays(const double table_bytes,
                                         const double row_bytes,
                                         const double saved_part) const {
  static constexpr double MOST_CACHED_BYTES = 7 << 20;
  static constexpr double NARROW_ROW_BYTES = 32;
  static constexpr double LEAST_SAVED_PART = 0.25;
  static constexpr idx_t TABLES_PER_SHARE = 4;
  const auto share = static_cast<double>(
    irs::CpuGroups::OfProcess().CacheBytesPerThread(number_of_threads));
  const auto cached_bytes = std::min(MOST_CACHED_BYTES, share) / tables_of_row;
  const auto misses_per_row = radix_ht.GetLayout().AllConstant() ? 1 : 3;
  const auto missed_part = 1 - std::min(1., cached_bytes / table_bytes);
  const auto misses_per_narrow_row = HasFewThreads()       ? 0.35
                                     : ThreadsShareCores() ? 0.6
                                                           : 0.5;
  return TABLES_PER_SHARE * table_bytes <=
           static_cast<double>(memory_limit) /
             static_cast<double>(number_of_threads) &&
         saved_part >= LEAST_SAVED_PART &&
         misses_per_row * missed_part <=
           saved_part * misses_per_narrow_row * row_bytes / NARROW_ROW_BYTES;
}

static bool PlanGrowth(const RadixHTGlobalSinkState& gstate,
                       RadixHTLocalSinkState& lstate) {
  static constexpr double MOST_GROUPS = 1 << 21;
  static constexpr double MOST_KNOWN_GROUPS = 0.99 * MOST_GROUPS;
  static constexpr double LEAST_SEEN_PART = 0.25;
  static constexpr idx_t SPARE_SHARE = 8;
  static constexpr double SAVED_BYTES_PER_SLOT = 11;
  static constexpr double MOST_CHANGE = 1.25;
  if (!lstate.may_grow) {
    return false;
  }
  auto& ht = *lstate.ht;
  const auto shares_groups =
    lstate.first_groups && lstate.first_groups->Shares();
  const auto seen = lstate.SeenInTable();
  const auto most_groups =
    shares_groups ? static_cast<double>(irs::SharedGroups::MostGroups(
                      gstate.first_groups->Most(), gstate.number_of_threads))
                  : MOST_GROUPS;
  const auto groups = lstate.looks.RareValues(seen, most_groups);
  if (!shares_groups &&
      (groups > MOST_KNOWN_GROUPS || seen.distinct < LEAST_SEEN_PART * groups ||
       lstate.looks.FindsMoreAndMore(seen, MOST_GROUPS))) {
    return false;
  }
  const auto rare_part =
    std::min(seen.draws, irs::DrawsForDistinct(seen.distinct, groups)) /
    (lstate.OfferedRows() - lstate.offered_before);
  const auto rare_rows = rare_part * gstate.input_rows /
                         static_cast<double>(gstate.number_of_threads);
  const auto expected_groups = LossyNumericCast<idx_t>(groups);
  const auto capacity = GroupedAggregateHashTable::GetCapacityForCount(
    expected_groups + expected_groups / SPARE_SHARE + 2 * STANDARD_VECTOR_SIZE);
  const auto row_bytes =
    static_cast<double>(ht.GetPartitionedData().SizeInBytes()) /
    static_cast<double>(ht.GetMaterializedCount());
  const auto table_bytes =
    groups * row_bytes + static_cast<double>(capacity * sizeof(ht_entry_t));
  const auto saved_rows =
    std::max(0., rare_rows - irs::ExpectedDistinct(groups, rare_rows));
  const auto pays_for = [&](const idx_t slots) {
    return saved_rows * row_bytes >=
           SAVED_BYTES_PER_SLOT * static_cast<double>(slots);
  };
  if (capacity <= ht.Capacity() || !pays_for(capacity) ||
      !gstate.GrowingPays(table_bytes, row_bytes, saved_rows / rare_rows)) {
    return false;
  }
  const auto planned_before = std::exchange(lstate.planned_groups, groups);
  if (!shares_groups && std::max(planned_before, groups) >
                          MOST_CHANGE * std::min(planned_before, groups)) {
    return false;
  }
  const auto roomy = GroupedAggregateHashTable::GetRoomyCapacity(
    expected_groups, gstate.SureCacheBytes());
  lstate.expected_groups = expected_groups;
  lstate.local_sink_capacity =
    pays_for(roomy) ? std::max(capacity, roomy) : capacity;
  lstate.grown_capacity = lstate.local_sink_capacity;
  lstate.new_part_before_growth = seen.distinct / seen.draws;
  lstate.may_grow = false;
  return true;
}

static bool HasGrownInVain(const RadixHTLocalSinkState& lstate) {
  static constexpr double LEAST_FEWER_NEW = 2;
  if (lstate.grown_capacity != lstate.local_sink_capacity) {
    return false;
  }
  const auto seen = lstate.SeenInTable();
  return LEAST_FEWER_NEW * seen.distinct / seen.draws >
         lstate.new_part_before_growth;
}

static void MakeRoom(const RadixHTGlobalSinkState& gstate,
                     RadixHTLocalSinkState& lstate) {
  static constexpr idx_t LOOKUPS_PER_GROUP = 8;
  auto& ht = *lstate.ht;
  const auto count = ht.Count() + STANDARD_VECTOR_SIZE;
  if (count <= lstate.roomy_groups) {
    return;
  }
  const auto cached_bytes = gstate.SureCacheBytes();
  lstate.roomy_groups =
    GroupedAggregateHashTable::RoomyThreshold(ht.Capacity(), cached_bytes);
  if (count <= lstate.roomy_groups) {
    return;
  }
  const auto rows_to_come =
    gstate.input_rows / static_cast<double>(gstate.number_of_threads) -
    static_cast<double>(ht.GetSinkCount());
  if (rows_to_come < static_cast<double>(LOOKUPS_PER_GROUP * count)) {
    return;
  }
  ht.Resize(
    std::max(2 * ht.Capacity(),
             GroupedAggregateHashTable::GetRoomyCapacity(count, cached_bytes)));
}

static void JoinBound(ClientContext& context, RadixHTGlobalSinkState& gstate,
                      RadixHTLocalSinkState& lstate) {
  auto& allocator = BufferAllocator::Get(context);
  lstate.groups_in_bound =
    std::make_unique<irs::GroupsInBound>(allocator, *gstate.group_bound);
  lstate.bounded_groups = std::make_unique<irs::BoundedGroups>(
    allocator, *gstate.group_bound, gstate.number_of_threads);
  if (lstate.ht->Count() != 0) {
    lstate.bounded_groups->TakeRowsOf(*lstate.ht);
  }
}

static void JoinFirstGroups(const RadixHTGlobalSinkState& gstate,
                            RadixHTLocalSinkState& lstate) {
  lstate.first_groups = std::make_unique<irs::FirstGroups>(
    *gstate.first_groups, gstate.number_of_threads,
    LossyNumericCast<idx_t>(gstate.input_rows));
  if (lstate.ht->GetSinkCount() != 0) {
    lstate.first_groups->ShareRowsOf(*lstate.ht);
  }
}

static bool AddToFirstGroups(const RadixHTGlobalSinkState& gstate,
                             RadixHTLocalSinkState& lstate, DataChunk& groups,
                             DataChunk& payload) {
  auto& ht = *lstate.ht;
  if (!lstate.first_groups) {
    if (ht.GetSinkCount() != 0 && !gstate.first_groups->HelpPrepare()) {
      ht.AddChunk(groups, payload);
      return true;
    }
    JoinFirstGroups(gstate, lstate);
  }
  return lstate.first_groups->AddTo(ht, groups, payload);
}

void RadixPartitionedHashTable::DecideLimit(GlobalSinkState& gstate_p,
                                            const irs::GroupLimiter limiter,
                                            const double expected_groups) {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  if (limiter == irs::GroupLimiter::None) {
    gstate.JudgeBeyond(expected_groups, gstate.likely_rows);
  } else {
    gstate.limit_use = LimitUse::CUTS_GROUPS;
  }
}

void RadixPartitionedHashTable::LeaveMemoryWithin(
  GlobalSinkState& gstate_p, std::shared_ptr<irs::GroupBound> bound) {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  gstate.first_groups.reset();
  gstate.group_bound = std::move(bound);
  gstate.limit_use = LimitUse::CUTS_GROUPS;
  gstate.config.SetRadixBitsToExternal();
}

void RadixPartitionedHashTable::TakeTable(
  GlobalSinkState& gstate_p, LocalSinkState& lstate_p,
  std::unique_ptr<GroupedAggregateHashTable> table) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  auto& lstate = downCast<RadixHTLocalSinkState>(lstate_p);
  lstate.ht = std::move(table);
  lstate.StartTable(gstate);
  if (gstate.limit_use.load(std::memory_order_acquire) ==
        LimitUse::CUTS_GROUPS &&
      gstate.first_groups) {
    JoinFirstGroups(gstate, lstate);
  }
  auto& ht = *lstate.ht;
  const auto radix_bits = gstate.config.GetRadixBits();
  const auto moves_rows = ht.GetRadixBits() != radix_bits;
  if (moves_rows) {
    ht.SetRadixBits(radix_bits);
    ht.Repartition(TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
  }
  if (moves_rows || ht.Capacity() != lstate.local_sink_capacity) {
    ht.Resize(lstate.local_sink_capacity);
  }
  SDB_IF_FAILURE("evict_taken_groups") {
    auto& pool = BufferPool::Get();
    pool.MissingFor(gstate.context, pool.GetMaxMemory());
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

static PartitionedTupleData& AbandonedData(ClientContext& context,
                                           RadixHTGlobalSinkState& gstate,
                                           RadixHTLocalSinkState& lstate,
                                           const idx_t radix_bits) {
  if (lstate.abandoned_data) {
    GrowAbandonedDataToRadixBits(context, gstate, lstate, radix_bits);
  } else {
    lstate.abandoned_data = std::make_unique<PartitionedTupleData>(
      BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(),
      MemoryTag::HASH_TABLE, radix_bits,
      gstate.radix_ht.GetLayout().ColumnCount() - 1, context);
  }
  return *lstate.abandoned_data;
}

static void AbandonHTData(ClientContext& context, GroupedAggregateHashTable& ht,
                          PartitionedTupleData& abandoned_data) {
  static const bool keeps_sharing = std::getenv("SIX_NOSTOP") != nullptr;
  if (!keeps_sharing) {
    ht.StopSharingBlocks();
  }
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

static void GrowExportedDataToRadixBits(ClientContext& context,
                                        RadixHTGlobalSinkState& gstate,
                                        RadixHTLocalSinkState& lstate,
                                        const idx_t radix_bits) {
  auto& exported = lstate.abandoned_exported_data;
  const auto partition_count =
    RadixPartitioning::NumberOfPartitions(radix_bits);
  if (!exported.empty() && exported.size() < partition_count) {
    GrowExportedData(context, gstate, exported, partition_count);
  }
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
  GrowExportedDataToRadixBits(context, gstate, lstate, radix_bits);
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

static bool FullTablesAreSmall(ClientContext& context,
                               const RadixHTGlobalSinkState& gstate,
                               const RadixHTLocalSinkState& lstate) {
  static constexpr idx_t TABLES_PER_SHARE = 4;
  const auto& ht = *lstate.ht;
  const auto share =
    BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() /
    gstate.number_of_threads;
  const auto full_table =
    GroupedAggregateHashTable::ResizeThreshold(lstate.local_sink_capacity) *
    (ht.GetPartitionedData().SizeInBytes() /
     std::max<idx_t>(ht.GetMaterializedCount(), 1));
  return TABLES_PER_SHARE * full_table <= share;
}

static bool MustLeaveMemory(ClientContext& context,
                            RadixHTGlobalSinkState& gstate,
                            RadixHTLocalSinkState& lstate) {
  static constexpr idx_t CHECKS_PER_DOUBLING = 8;
  const auto bytes = lstate.ht->GetPartitionedData().SizeInBytes();
  const auto added =
    bytes - std::min(bytes, std::exchange(lstate.last_bytes, bytes));
  if (bytes <= gstate.GetThreadLimit() || bytes < lstate.next_check_bytes) {
    return false;
  }
  auto step = bytes / CHECKS_PER_DOUBLING;
  lstate.next_check_bytes = bytes + step;
  if (FullTablesAreSmall(context, gstate, lstate)) {
    return false;
  }
  if (gstate.external) {
    return true;
  }
  {
    const absl::MutexLock guard{gstate.lock};
    if (bytes > gstate.GetThreadLimit()) {
      GrowReservation(context, gstate,
                      lstate.ht->GetAggregateAllocator()->AllocationSize(),
                      bytes);
    }
  }
  if (bytes <= gstate.GetThreadLimit()) {
    return false;
  }
  const auto least_step = 2 * std::max(gstate.block_alloc_size, added);
  while (BufferPool::Get().MissingFor(
           context, gstate.number_of_threads * (step + least_step)) != 0) {
    if (step <= least_step) {
      gstate.config.SetRadixBitsToExternal();
      return true;
    }
    step /= 2;
  }
  lstate.next_check_bytes = bytes + step;
  return false;
}

static idx_t TableSize(const RadixHTGlobalSinkState& gstate,
                       const GroupedAggregateHashTable& ht,
                       const idx_t rows_to_come) {
  const auto& rows = ht.GetPartitionedData();
  const auto slots_size = ht.Capacity() * sizeof(ht_entry_t);
  if (!gstate.radix_ht.StoresHashOnly()) {
    return rows.SizeInBytes() + slots_size;
  }
  const auto grows = ht.Count() + rows_to_come > ht.ResizeThreshold();
  return rows.GetAllocatedSizeInBytes() + (grows ? 3 : 1) * slots_size;
}

static void KeepWithinLimit(ClientContext& context,
                            RadixHTGlobalSinkState& gstate,
                            RadixHTLocalSinkState& lstate,
                            const idx_t rows_to_come) {
  auto& config = gstate.config;
  auto& ht = *lstate.ht;
  if (lstate.bounded_groups) {
    lstate.bounded_groups->ReadNewGroups(ht);
  }

  // Check if we're approaching the memory limit
  const auto aggregate_allocator_size =
    ht.GetAggregateAllocator()->AllocationSize();
  const auto total_size =
    aggregate_allocator_size + TableSize(gstate, ht, rows_to_come);
  gstate.held_bytes.fetch_add(
    total_size - std::exchange(lstate.held_bytes, total_size),
    std::memory_order_relaxed);
  if (!gstate.IsOverLimit(total_size)) {
    return;
  }
  // We're over the thread memory limit
  if (!gstate.external) {
    // We haven't yet triggered out-of-core behavior, but maybe we don't have
    // to, grab the lock and check again
    const absl::MutexLock guard{gstate.lock};
    if (!gstate.IsOverLimit(total_size)) {
      return;
    }
    // Out-of-core would be triggered below, update minimum reservation and
    // try to increase the reservation
    GrowReservation(context, gstate, aggregate_allocator_size, total_size);
    if (!gstate.IsOverLimit(total_size)) {
      return;
    }
  }

  if (!config.SetRadixBitsToExternal()) {
    return;
  }
  SDB_IF_FAILURE("groups_leave_memory") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  // We're approaching the memory limit, unpin the data
  const auto external_radix_bits = config.GetRadixBits();
  auto& abandoned_data =
    AbandonedData(context, gstate, lstate, external_radix_bits);
  ht.SetRadixBits(external_radix_bits);
  AbandonHTData(context, ht, abandoned_data);
}

std::shared_ptr<GlobalSourceState> SourceStateOf(Pipeline& pipeline);

template <auto GET>
struct OpenPipeline {
  friend std::shared_ptr<GlobalSourceState> SourceStateOf(Pipeline& pipeline) {
    return (pipeline.*GET)();
  }
};
template struct OpenPipeline<&Pipeline::GetSourceState>;

arena_vector<arena_ptr<TupleDataSegment>>& SegmentsOf(
  TupleDataCollection& data);

template <auto MEMBER>
struct OpenSegments {
  friend arena_vector<arena_ptr<TupleDataSegment>>& SegmentsOf(
    TupleDataCollection& data) {
    return data.*MEMBER;
  }
};
template struct OpenSegments<&TupleDataCollection::segments>;

static double RowsAtTheEnd(ExecutionContext& context,
                           const RadixHTGlobalSinkState& gstate,
                           const RadixHTLocalSinkState& lstate);

static bool CountStoredRows(RadixHTGlobalSinkState& gstate,
                            RadixHTLocalSinkState& lstate,
                            const idx_t least_rows) {
  const auto rows = lstate.ht->GetMaterializedCount();
  if (!gstate.asks_source || rows - lstate.stored_rows < least_rows) {
    return false;
  }
  if ((Way().stops && lstate.ht->GetRadixBits() >= 6) ||
      (Way().first_table && least_rows != 0 && lstate.table_count > 1)) {
    return false;
  }
  ++six::asks_made;
  gstate.stored_rows.fetch_add(rows - std::exchange(lstate.stored_rows, rows),
                               std::memory_order_relaxed);
  return true;
}

static bool EndsBeforeSource(Pipeline& pipeline) {
  return absl::c_any_of(
    pipeline.GetIntermediateOperators(), [](const PhysicalOperator& op) {
      return op.type == PhysicalOperatorType::STREAMING_LIMIT;
    });
}

static constexpr idx_t TABLES_PER_PARTITION = 3;

static bool ExpectsManyRows(const RadixHTGlobalSinkState& gstate,
                            const GroupedAggregateHashTable& ht) {
  static constexpr idx_t TABLES_PER_THREAD = 2;
  const auto knows_rows = gstate.likely_rows == gstate.input_rows;
  if (!knows_rows || gstate.Pruning() ||
      gstate.radix_ht.op.group_limit.limit.IsValid()) {
    return false;
  }
  const auto& config = gstate.config;
  const auto kept_part = static_cast<double>(ht.GetMaterializedCount()) /
                         static_cast<double>(ht.GetSinkCount());
  const auto partitions =
    RadixPartitioning::NumberOfPartitions(config.GetRadixBits());
  const auto many_rows = std::max(
    TABLES_PER_PARTITION * partitions * config.sink_capacity,
    TABLES_PER_THREAD * gstate.number_of_threads *
      GroupedAggregateHashTable::ResizeThreshold(config.sink_capacity));
  return gstate.input_rows * kept_part > static_cast<double>(many_rows);
}

static bool GroupsFitOneTable(const RadixHTGlobalSinkState& gstate,
                              const RadixHTLocalSinkState& lstate) {
  const auto seen = lstate.SeenInTable();
  const auto most_groups = static_cast<double>(
    GroupedAggregateHashTable::ResizeThreshold(gstate.config.sink_capacity));
  return seen.draws != 0 &&
         lstate.looks.RareValues(seen, most_groups) < most_groups;
}

static std::optional<bool> ManyRowsToCome(ExecutionContext& context,
                                          const RadixHTGlobalSinkState& gstate,
                                          const RadixHTLocalSinkState& lstate) {
  if (!lstate.six_source && context.pipeline) {
    lstate.six_source = SourceStateOf(*context.pipeline);
  }
  const auto* const source_state = lstate.six_source.get();
  const auto knows_rows = gstate.likely_rows == gstate.input_rows;
  if (Way().expects && gstate.asks_source &&
      gstate.radix_ht.op.group_limit.limit.IsValid()) {
    const auto rows = RowsAtTheEnd(context, gstate, lstate) /
                      static_cast<double>(gstate.number_of_threads);
    const auto partitions =
      RadixPartitioning::NumberOfPartitions(gstate.config.GetRadixBits());
    return gstate.config.GetRadixBits() < 6 &&
           rows * static_cast<double>(gstate.config.row_width) /
               static_cast<double>(partitions) >
             gstate.config.BLOCK_FILL_FACTOR *
               static_cast<double>(gstate.block_alloc_size) &&
           !GroupsFitOneTable(gstate, lstate);
  }
  const auto has_limit = gstate.radix_ht.op.group_limit.limit.IsValid();
  const auto asks_everywhere =
    Way().general && (knows_rows || has_limit || gstate.Pruning());
  const auto asks_plan_only =
    Way().one_question && knows_rows && !gstate.Pruning();
  if (gstate.asks_source && (asks_everywhere || asks_plan_only)) {
    const auto& config = gstate.config;
    const auto partitions =
      RadixPartitioning::NumberOfPartitions(config.GetRadixBits());
    const auto rows = LossyNumericCast<idx_t>(
      std::max(0., RowsAtTheEnd(context, gstate, lstate) -
                     static_cast<double>(gstate.stored_rows)) /
      static_cast<double>(partitions));
    const auto bytes =
      GroupedAggregateHashTable::GetCapacityForCount(rows) *
        sizeof(ht_entry_t) +
      (gstate.radix_ht.StoresHashOnly() ? 0 : rows * config.row_width);
    return config.GetRadixBits() < 6 &&
           static_cast<double>(bytes) > Way().tables * (1 << 20) &&
           !GroupsFitOneTable(gstate, lstate);
  }
  if (!gstate.asks_source || !source_state || gstate.Pruning() ||
      EndsBeforeSource(*context.pipeline)) {
    return std::nullopt;
  }
  const auto read = context.pipeline->GetSource()->GetProgress(
    context.client, const_cast<GlobalSourceState&>(*source_state));
  if (!read.IsValid() || read.done == 0) {
    return std::nullopt;
  }
  const auto& config = gstate.config;
  const auto partitions =
    RadixPartitioning::NumberOfPartitions(config.GetRadixBits());
  const auto table_of_merge = gstate.radix_ht.StoresHashOnly()
                                ? DifferentHashes::CACHED_CAPACITY
                                : config.sink_capacity;
  const auto many_rows =
    Way().tables * static_cast<double>(partitions * table_of_merge);
  const auto read_part = read.ProgressDone();
  const auto rows_to_come =
    static_cast<double>(gstate.stored_rows) * (1 - read_part) / read_part;
  const auto fills_cache = [&] {
    const auto rows = LossyNumericCast<idx_t>(
      rows_to_come / static_cast<double>(partitions));
    const auto slots = GroupedAggregateHashTable::GetCapacityForCount(rows);
    const auto bytes =
      slots * sizeof(ht_entry_t) +
      (gstate.radix_ht.StoresHashOnly() ? 0 : rows * config.row_width);
    return static_cast<double>(bytes) > Way().tables * (1 << 20);
  };
  const auto goes =
    (Way().in_bytes ? fills_cache() : rows_to_come > many_rows) &&
    config.GetRadixBits() < 6 &&
    !(Way().checks_groups && GroupsFitOneTable(gstate, lstate));
  if (goes) {
    six::Note("to come", 2, static_cast<int64_t>(rows_to_come));
    six::Note("counted", 2, static_cast<int64_t>(gstate.stored_rows.load()));
    six::Note("read", 2, static_cast<int64_t>(read_part * 100000));
  }
  return goes;
}

static double RowsAtTheEnd(ExecutionContext& context,
                           const RadixHTGlobalSinkState& gstate,
                           const RadixHTLocalSinkState& lstate) {
  if (gstate.likely_rows == gstate.input_rows) {
    const auto& ht = *lstate.ht;
    return gstate.input_rows * static_cast<double>(ht.GetMaterializedCount()) /
           static_cast<double>(std::max<idx_t>(ht.GetSinkCount(), 1));
  }
  const auto* const source_state = lstate.six_source.get();
  if (!source_state) {
    return 0;
  }
  const auto read = context.pipeline->GetSource()->GetProgress(
    context.client, const_cast<GlobalSourceState&>(*source_state));
  return !read.IsValid() || read.done == 0
           ? 0
           : static_cast<double>(gstate.stored_rows) / read.ProgressDone();
}

static bool FollowPartitions(const RadixHTGlobalSinkState& gstate,
                             RadixHTLocalSinkState& lstate,
                             const bool combine) {
  auto& ht = *lstate.ht;
  const auto radix_bits = gstate.config.GetRadixBits();
  if (RadixPartitioning::RadixBitsOfPowerOfTwo(
        ht.GetPartitionedData().PartitionCount()) == radix_bits) {
    return false;
  }
  const auto reads_rows_again =
    !combine && gstate.radix_ht.op.group_limit.limit.IsValid();
  const six::Scope scope{combine ? "move at end" : "move",
                         static_cast<int64_t>(ht.GetMaterializedCount())};
  ht.SetRadixBits(radix_bits);
  ht.Repartition(reads_rows_again
                   ? TupleDataPinProperties::KEEP_EVERYTHING_PINNED
                   : TupleDataPinProperties::UNPIN_AFTER_DONE);
  return true;
}

void MaybeRepartition(ExecutionContext& context, RadixHTGlobalSinkState& gstate,
                      RadixHTLocalSinkState& lstate, const bool combine) {
  auto& config = gstate.config;
  auto& ht = *lstate.ht;

  // We can go external when there are few threads, but we shouldn't repartition
  // here
  if (!combine && gstate.number_of_threads <=
                    RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
    return;
  }

  const auto partition_count = ht.GetPartitionedData().PartitionCount();
  const auto many_rows =
    combine ? std::nullopt : ManyRowsToCome(context, gstate, lstate);
  const auto rows = lstate.ht->GetMaterializedCount();
  const auto row_size_per_partition =
    std::max(rows, lstate.expected_groups) *
    ht.GetPartitionedData().GetLayout().GetRowWidth() / partition_count;
  if (!(Way().is_alone && many_rows) && rows != 0 &&
      row_size_per_partition >
        LossyNumericCast<idx_t>(config.BLOCK_FILL_FACTOR *
                                static_cast<double>(gstate.block_alloc_size))) {
    // We crossed our block filling threshold, try to increment radix bits
    auto width = RadixHTConfig::ROW_WIDTH_THRESHOLD_TWO;
    if (const auto pruning = gstate.Pruning();
        pruning && double(pruning->Floor()) <=
                     pruning->MeanAmount(ht.GetSinkCount(), rows)) {
      width = ht.GetPartitionedData().SizeInBytes() / rows;
    }
    config.RaiseRadixBits(width);
  } else if ((!Way().one_question && ExpectsManyRows(gstate, ht)) ||
             many_rows.value_or(false)) {
    config.RaiseRadixBits(RadixHTConfig::ROW_WIDTH_THRESHOLD_TWO);
  }
  FollowPartitions(gstate, lstate, combine);
}

static void AskSource(ExecutionContext& context, RadixHTGlobalSinkState& gstate,
                      RadixHTLocalSinkState& lstate) {
  if (gstate.number_of_threads <=
      RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
    return;
  }
  if (ManyRowsToCome(context, gstate, lstate).value_or(false)) {
    gstate.config.RaiseRadixBits(RadixHTConfig::ROW_WIDTH_THRESHOLD_TWO);
  }
  if (FollowPartitions(gstate, lstate, false)) {
    lstate.AbandonTable();
  }
}

static void AbandonRows(ClientContext& context, RadixHTGlobalSinkState& gstate,
                        RadixHTLocalSinkState& lstate) {
  auto& ht = *lstate.ht;
  lstate.AbandonTable();
  AbandonHTData(context, ht,
                AbandonedData(context, gstate, lstate, ht.GetRadixBits()));
  if (gstate.spill_plan) {
    ExportAbandonedData(context, gstate, lstate);
    ht.GetAggregateAllocator()->Destroy();
  }
}

static void FinishChunk(ExecutionContext& execution,
                        RadixHTGlobalSinkState& gstate,
                        RadixHTLocalSinkState& lstate,
                        const LimitUse limit_use) {
  auto& context = execution.client;
  six::may_share = gstate.may_share;
  auto& ht = *lstate.ht;
  // Decide whether we should adapt our strategy to the data
  if (!lstate.adapted && lstate.ht->GetSinkCount() >=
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
      GrowReservation(context, gstate, aggregate_allocator_size,
                      RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR *
                        aggregate_allocator_size);
    }
  }

  const auto full_count =
    GroupedAggregateHashTable::ResizeThreshold(lstate.local_sink_capacity);
  lstate.looks.Note(lstate.SeenInTable());
  const auto most_new_groups =
    lstate.bounded_groups ? 2 * STANDARD_VECTOR_SIZE : STANDARD_VECTOR_SIZE;
  // The state check matters for few groups with large states: those never fill
  // the hash table, but their arena must still be flushed and exported before
  // it exhausts the limit.
  const auto is_full = ht.Count() + most_new_groups >= full_count;
  const auto is_done =
    is_full || (gstate.spill_plan && StatePressureExceeded(gstate, ht));
  const auto asks =
    CountStoredRows(
      gstate, lstate,
      is_full ? 0 : full_count / (Way().is_full ? 4 : Way().steps)) &&
    !Way().is_full;
  if (limit_use == LimitUse::UNDECIDED && IsJudgementDue(gstate, lstate)) {
    HelpJudgeLimit(context, gstate, lstate);
  }
  if (gstate.config.GrowsTables() && !gstate.external && !gstate.found_groups) {
    MakeRoom(gstate, lstate);
  }
  if (!is_done && !MustLeaveMemory(context, gstate, lstate)) {
    if (asks) {
      AskSource(execution, gstate, lstate);
    } else if (Way().follows && gstate.asks_source && !gstate.external &&
               FollowPartitions(gstate, lstate, false)) {
      lstate.AbandonTable();
    }
    return;
  }

  auto grows = false;
  if (is_done && (!gstate.config.GrowsTables() || gstate.external)) {
    if (auto pruning = gstate.Pruning();
        pruning && pruning->Samples() && !lstate.sampled) {
      pruning->Sample(ht);
      lstate.sampled = true;
    }
    if (is_full && !gstate.external && !ht.SkipsLookups()) {
      grows = PlanGrowth(gstate, lstate);
      if (!grows && !lstate.adapted && MostlyUnique(gstate, lstate)) {
        ht.SkipLookups();
        ht.EnableHLL(false);
        lstate.adapted = true;
      }
    }
    if (is_full && !grows && gstate.lookups_may_rest &&
        ht.Capacity() == gstate.config.sink_capacity) {
      AdaptLookups(gstate, lstate);
    }
    // 'Reset' the HT without taking its data, we can just keep appending to the
    // same collection This only works because we never resize the HT We don't
    // do this when running with 1 or 2 threads, it only makes sense when
    // there's many threads
    if (!grows) {
      const auto shrinks = is_full && HasGrownInVain(lstate);
      lstate.AbandonTable();
      if (shrinks) {
        lstate.grown_capacity = 0;
        lstate.expected_groups = 0;
        lstate.local_sink_capacity = lstate.least_capacity;
        ht.Resize(lstate.local_sink_capacity);
      }
    }
  }

  // Check if we need to repartition
  const auto radix_bits_before = ht.GetRadixBits();
  KeepWithinLimit(context, gstate, lstate, STANDARD_VECTOR_SIZE);
  if (is_done) {
    MaybeRepartition(execution, gstate, lstate, false);
  }
  if (ht.GetMaterializedCount() == 0) {
    lstate.next_check_bytes = 0;
  }
  const auto has_all_rows =
    !gstate.external && radix_bits_before == ht.GetRadixBits();

  if (!has_all_rows && ht.Count() != 0) {
    // The rows are elsewhere, but we didn't clear the pointer table / reset the
    // count because this table grows
    lstate.AbandonTable();
    if (gstate.external && ht.Capacity() != lstate.local_sink_capacity) {
      ht.Resize(lstate.local_sink_capacity);
    }
  }
  if (grows && ht.Capacity() != lstate.local_sink_capacity) {
    if (ht.Count() != ht.GetMaterializedCount()) {
      lstate.AbandonTable();
    }
    ht.Resize(lstate.local_sink_capacity);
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
    AbandonRows(context, gstate, lstate);
  }
}

SinkResultType RadixPartitionedHashTable::Sink(ExecutionContext& context,
                                               DataChunk& chunk,
                                               OperatorSinkInput& input,
                                               DataChunk& payload_input) const {
  auto& group_chunk =
    downCast<RadixHTLocalSinkState>(input.local_state).group_chunk;
  PopulateGroupChunk(group_chunk, chunk);
  return SinkGroups(context, group_chunk, input, payload_input);
}

SinkResultType RadixPartitionedHashTable::SinkGroups(ExecutionContext& context,
                                                     DataChunk& groups,
                                                     OperatorSinkInput& input,
                                                     DataChunk& payload) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(input.global_state);
  auto& lstate = downCast<RadixHTLocalSinkState>(input.local_state);
  if (gstate.found_groups && !gstate.found_groups->IsOpen()) {
    return SinkResultType::FINISHED;
  }
  if (!lstate.ht) {
    lstate.CreateTable(context.client, *this, gstate, groups.size());
  }

  if (StoresHashOnly() && lstate.DropNulls(groups)) {
    if (!gstate.has_null_group) {
      gstate.has_null_group = true;
    }
    if (groups.size() == 0) {
      return SinkResultType::NEED_MORE_INPUT;
    }
  }
  if (gstate.pruning) {
    gstate.pruning->CheckSigns(payload);
  }

  auto& ht = *lstate.ht;
  auto limit_use = gstate.limit_use.load(std::memory_order_acquire);
  SDB_IF_FAILURE("limit_groups_once_divided") {
    if (gstate.first_groups && lstate.table_count == 1) {
      limit_use = LimitUse::UNDECIDED;
    } else if (gstate.first_groups && !lstate.first_groups) {
      auto& pool = BufferPool::Get();
      pool.MissingFor(gstate.context, pool.GetMaxMemory());
    }
  }
  if (gstate.found_groups) {
    if (!lstate.found_groups) {
      lstate.found_groups = std::make_unique<irs::FoundGroups>(
        *gstate.found_groups, gstate.number_of_threads);
    }
    lstate.found_groups->AddTo(ht, groups);
    if (!gstate.found_groups->IsOpen()) {
      return SinkResultType::FINISHED;
    }
  } else if (limit_use != LimitUse::CUTS_GROUPS) {
    ht.AddChunk(groups, payload);
  } else if (gstate.first_groups) {
    if (!AddToFirstGroups(gstate, lstate, groups, payload)) {
      return SinkResultType::NEED_MORE_INPUT;
    }
  } else if (gstate.group_bound) {
    if (!lstate.bounded_groups) {
      JoinBound(context.client, gstate, lstate);
    }
    auto& in_bound = *lstate.groups_in_bound;
    if (in_bound.Select(groups, payload) == 0 ||
        lstate.bounded_groups->CountAhead(ht, in_bound, groups, payload) == 0) {
      return SinkResultType::NEED_MORE_INPUT;
    }
    lstate.bounded_groups->AddTo(ht, in_bound);
    context.bound_keeper = lstate;
  } else {
    ht.AddChunk(groups, payload);
  }
  FinishChunk(context, gstate, lstate, limit_use);
  return SinkResultType::NEED_MORE_INPUT;
}

void RadixPartitionedHashTable::TakeGroups(
  ExecutionContext& context, GlobalSinkState& gstate_p,
  LocalSinkState& lstate_p,
  std::unique_ptr<GroupedAggregateHashTable> groups) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  auto& lstate = downCast<RadixHTLocalSinkState>(lstate_p);
  if (!lstate.ht && groups->GetAggregateAllocator()->SizeInBytes() != 0) {
    lstate.ht = std::move(groups);
    lstate.StartTable(gstate);
    lstate.ht->SetRadixBits(gstate.config.GetRadixBits());
    AbandonRows(context.client, gstate, lstate);
    return;
  }
  irs::GroupBoundFilter filter(BufferAllocator::Get(context.client),
                               *gstate.group_bound);
  SelectionVector sel(STANDARD_VECTOR_SIZE);
  std::array<data_ptr_t, STANDARD_VECTOR_SIZE> taken;
  groups->GiveRows(
    [&](const TupleDataCollection& data, Vector& rows, const idx_t count) {
      const auto kept = filter.Select(data, rows, count, sel);
      const auto* const locations = FlatVector::GetData<data_ptr_t>(rows);
      for (idx_t i = 0; i < kept; i++) {
        taken[i] = locations[kept == count ? i : sel.get_index(i)];
      }
      TakeRows(context, gstate, lstate, std::span(taken).first(kept));
    });
}

void RadixPartitionedHashTable::TakeRows(
  ExecutionContext& context, GlobalSinkState& gstate_p,
  LocalSinkState& lstate_p, const std::span<data_ptr_t> rows) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  auto& lstate = downCast<RadixHTLocalSinkState>(lstate_p);
  if (!lstate.ht) {
    lstate.CreateTable(context.client, *this, gstate, rows.size());
  }
  for (idx_t begin = 0; begin < rows.size(); begin += STANDARD_VECTOR_SIZE) {
    context.client.InterruptCheck();
    const auto count =
      std::min<idx_t>(rows.size() - begin, STANDARD_VECTOR_SIZE);
    lstate.ht->CopyRows(rows.data() + begin, count);
    FinishChunk(context, gstate, lstate, LimitUse::CUTS_GROUPS);
  }
}

void RadixPartitionedHashTable::Combine(ExecutionContext& context,
                                        GlobalSinkState& gstate_p,
                                        LocalSinkState& lstate_p) const {
  auto& gstate = downCast<RadixHTGlobalSinkState>(gstate_p);
  auto& lstate = downCast<RadixHTLocalSinkState>(lstate_p);
  if (!lstate.ht) {
    return;
  }
  const six::Scope scope{
    "combine", static_cast<int64_t>(lstate.ht->GetMaterializedCount())};
  absl::Cleanup note_blocks = [] {
    six::Note("blocks", 2, std::exchange(six::blocks_made, 0));
    six::Note("asks", 2, std::exchange(six::asks_made, 0));
  };
  if (auto pruning = gstate.Pruning(); pruning && pruning->Samples()) {
    pruning->Sample(*lstate.ht);
  }

  // Set any_combined, then check one last time whether we need to repartition
  if (!gstate.any_combined) {
    const absl::MutexLock guard{gstate.lock};
    gstate.any_combined = true;
  }
  KeepWithinLimit(context.client, gstate, lstate, 0);
  if (lstate.bounded_groups) {
    lstate.bounded_groups->AddPoints();
  }
  MaybeRepartition(context, gstate, lstate, true);

  auto& ht = *lstate.ht;
  auto lstate_data =
    ht.AcquirePartitionedData(gstate.TakeSpareData(ht.GetRadixBits()));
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
    GrowExportedDataToRadixBits(context.client, gstate, lstate,
                                gstate.config.GetRadixBits());
    D_ASSERT(lstate.abandoned_data->PartitionCount() ==
             lstate.ht->GetPartitionedData().PartitionCount());
    D_ASSERT(
      lstate.abandoned_data->PartitionCount() ==
      RadixPartitioning::NumberOfPartitions(gstate.config.GetRadixBits()));
    lstate.abandoned_data->Combine(*lstate_data);
  } else {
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
  gstate.sink_data.Add(std::make_unique<RadixHTSinkData>(
    std::move(lstate.abandoned_data), lstate.table_count,
    gstate.keep_spare_data));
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
  const six::Scope scope{"finalize"};
  const absl::MutexLock guard{gstate.lock};
  D_ASSERT(!gstate.finalized);

  if (gstate.group_bound) {
    gstate.group_bound->known_groups.Reset();
  }
  std::vector<idx_t> table_counts;
  if (const auto sink_data = gstate.sink_data.Take()) {
    gstate.uncombined_data = std::move(sink_data->data);
    table_counts = std::move(sink_data->table_counts);
    gstate.spare_data.append_range(
      std::views::as_rvalue(sink_data->spare_data));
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
      auto& filled = *gstate.partitions.back();
      if (table_counts[i] <= 1 && !filled.exported_data) {
        gstate.finalize_done++;
        filled.finalized = true;
        filled.group_count = filled.data->Count();
        filled.state = AggregatePartitionState::READY_TO_SCAN;
      }
    }
  } else {
    gstate.count_before_combining = 0;
  }
  if (gstate.has_null_group) {
    D_ASSERT(StoresHashOnly() && !gstate.partitions.empty());
    gstate.partitions.front()->group_count++;
    gstate.count_before_combining++;
  }

  six::Note("stored", 2, static_cast<int64_t>(gstate.count_before_combining));
  six::Note("partitions", 2, static_cast<int64_t>(gstate.partitions.size()));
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
  idx_t uncombined = 0;
  for (auto& partition : sink.partitions) {
    if ((partition->data && partition->data->Count() != 0) ||
        (partition->exported_data && partition->exported_data->Count() != 0)) {
      filled++;
      uncombined += !partition->finalized.load(std::memory_order_relaxed);
    }
  }
  if (op.StopsAtLimit()) {
    filled = std::max(uncombined, std::min(filled, sink.count_before_combining /
                                                     STANDARD_VECTOR_SIZE));
  }
  const auto max_threads = std::min<idx_t>(
    TaskScheduler::QueryThreads(sink.context), std::max<idx_t>(filled, 1));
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
  //! For synchronizing the source phase
  std::atomic<bool> finished;
  //! The client context
  ClientContext& context;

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

struct GroupRankSource {
  GroupRankSource(Allocator& allocator, GroupRank& rank,
                  const TupleDataLayout& layout, idx_t threads)
    : filter(allocator, rank.keyed_rows.OrderTypes(),
             rank.keyed_rows.OrderModifiers()),
      top(allocator, rank.keyed_rows, irs::TopNRows::Texts::Copied, threads,
          rank.known) {
    auto types = rank.keyed_rows.OrderTypes();
    types.emplace_back(LogicalType::POINTER);
    chunk.Initialize(allocator, types);
    if (!rank.group_columns.empty()) {
      TupleDataCollection::InitializeChunkState(gather_state, layout.GetTypes(),
                                                rank.group_columns);
    }
  }

  DataChunk chunk;
  TupleDataChunkState gather_state;
  SortKeyBoundaryFilter filter;
  SelectionVector sel{STANDARD_VECTOR_SIZE};
  irs::TopNRows top;
  std::vector<data_ptr_t> rows;
  idx_t emitted = 0;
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
  irs::GroupBoundFilter& BoundFilter(RadixHTGlobalSinkState& sink);
  idx_t DropBeyondBound(RadixHTGlobalSinkState& sink,
                        GroupedAggregateHashTable::PartitionChunks& chunks,
                        ValidityMask& alive);
  idx_t SelectFirstGroups(const irs::SharedGroups& first_groups,
                          const Vector& row_locations, idx_t count);
  idx_t GatherGroupsOfLimit(RadixHTGlobalSinkState& sink,
                            RadixHTGlobalSourceState& gstate,
                            AggregatePartition& partition, Vector& rows,
                            idx_t count);
  void CombinePruned(RadixHTGlobalSinkState& sink,
                     RadixHTGlobalSourceState& gstate,
                     AggregatePartition& partition, idx_t radix_bits,
                     idx_t max_slice_bits);
  void Scan(RadixHTGlobalSinkState& sink, RadixHTGlobalSourceState& gstate,
            DataChunk& chunk);
  void ScanHashes(RadixHTGlobalSinkState& sink,
                  RadixHTGlobalSourceState& gstate,
                  AggregatePartition& partition, DataChunk& chunk);
  void SelectRanked(RadixHTGlobalSinkState& sink,
                    RadixHTGlobalSourceState& gstate,
                    AggregatePartition& partition);
  void RankRows(const GroupRank& rank, TupleDataCollection& data, Vector& rows,
                idx_t count);
  void NoteAmounts(GroupPruning& pruning, const data_ptr_t rows[], idx_t count);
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
  std::unique_ptr<DifferentHashes> different_hashes;

 private:
  //! Allocator and layout for finalizing state
  const TupleDataLayout& layout;
  ArenaAllocator aggregate_allocator;
  RowOperationsState row_state;

  //! State and chunk for scanning
  TupleDataScanState scan_state;
  DataChunk scan_chunk;
  idx_t scan_row_offset = 0;
  DataChunk location_chunk;
  DataChunk hash_chunk;
  Vector alive_row_locations;
  Vector kept_row_locations;
  std::vector<std::unique_ptr<Vector>> alive_cast_vectors;
  SelectionVector bound_sel{STANDARD_VECTOR_SIZE};
  std::unique_ptr<irs::GroupBoundFilter> bound;
  std::unique_ptr<TopCandidates> candidates;
  idx_t candidates_partition = DConstants::INVALID_INDEX;
  std::unique_ptr<RowBins> bins;
  std::vector<int64_t> top_amounts;
  std::unique_ptr<GroupRankSource> rank_source;
  bool ranked = false;
  bool notes_amounts = false;
  bool selects_rows = false;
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
  : finished(false),
    context(context_p),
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
    lstate.different_hashes.reset();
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unexpected AggregatePartitionState in "
                              "RadixHTLocalSourceState::Finalize!"));
  }
}

RadixHTLocalSourceState::RadixHTLocalSourceState(
  ExecutionContext& context, const RadixPartitionedHashTable& radix_ht)
  : layout(radix_ht.GetLayout()),
    aggregate_allocator(BufferAllocator::Get(context.client)),
    row_state(aggregate_allocator),
    alive_row_locations(LogicalType::POINTER),
    kept_row_locations(LogicalType::POINTER) {
  scan_chunk.Initialize(BufferAllocator::Get(context.client),
                        radix_ht.ScanChunkTypes());
  alive_cast_vectors.resize(radix_ht.group_types.size());
  ResetForReuse();
}

void RadixHTLocalSourceState::ResetForReuse() {
  task = RadixHTSourceTaskType::NO_TASK;
  task_idx = DConstants::INVALID_INDEX;
  ht.reset();
  different_hashes.reset();
  scan_status = RadixHTScanStatus::DONE;
  aggregate_allocator.Reset();
  row_state.addresses.reset();
  scan_state.Reset();
  scan_chunk.Reset();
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unexpected RadixHTSourceTaskType in ExecuteTask!"));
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
  const auto ranks = sink.rank && sink.rank->DropsMost(partition.data->Count(),
                                                       sink.partitions.size());
  if (ranks) {
    if (!candidates) {
      candidates = std::make_unique<TopCandidates>(pruning);
    }
    candidates_partition = task_idx;
  }
  const irs::PrunedMergeInput input{
    .pruning = pruning,
    .bins = *bins,
    .candidates = ranks ? candidates.get() : nullptr,
    .layout = layout,
    .radix_bits = radix_bits,
    .most_slice_bits = max_slice_bits,
    .table_groups = sink.config.sink_capacity,
    .most_capacity = FinalizeCapacityLimit(gstate.context, *partition.data),
    .mean_amount =
      pruning.MeanAmount(sink.sink_rows, sink.count_before_combining),
    .has_combined_rows = sink.count_before_combining < sink.sink_rows,
  };
  const auto plan = irs::PlanMerge(input, *partition.data);
  if (!ht) {
    ht = sink.radix_ht.CreateHT(gstate.context, plan.capacity, 0);
  } else {
    ht->Abandon(plan.capacity);
  }
  partition.combine_chunk_count = partition.data->ChunkCount();
  partition.combined_in_place = true;
  irs::PrunedMerge merge(input, plan, *ht, partition.data, partition.alive);
  partition.group_count = merge.Run(partition.combined_chunks);
  if (ranks &&
      !sink.rank->DropsMost(partition.group_count, sink.partitions.size())) {
    partition.data->Unpin();
  }
}

irs::GroupBoundFilter& RadixHTLocalSourceState::BoundFilter(
  RadixHTGlobalSinkState& sink) {
  if (!bound) {
    bound = std::make_unique<irs::GroupBoundFilter>(
      BufferAllocator::Get(sink.context), *sink.group_bound);
  }
  return *bound;
}

idx_t RadixHTLocalSourceState::DropBeyondBound(
  RadixHTGlobalSinkState& sink,
  GroupedAggregateHashTable::PartitionChunks& chunks, ValidityMask& alive) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto count = chunks.Count();
  if (!sink.group_bound) {
    return count;
  }
  const auto kept = BoundFilter(sink).Select(
    chunks.Collection(), chunks.RowLocations(), count, bound_sel);
  if (kept == count) {
    return count;
  }
  validity_t dropped[ValidityMask::STANDARD_ENTRY_COUNT];
  for (idx_t entry = 0; entry * BITS < count; entry++) {
    dropped[entry] =
      ValidityMask::EntryWithValidBits(std::min(count - entry * BITS, BITS));
  }
  for (idx_t i = 0; i < kept; i++) {
    const auto row = bound_sel.get_index(i);
    dropped[row / BITS] &= ~(validity_t(1) << (row % BITS));
  }
  ht->DropRows(chunks.Rows(), dropped, count, alive, chunks.Offset());
  return kept;
}

idx_t RadixHTLocalSourceState::SelectFirstGroups(
  const irs::SharedGroups& first_groups, const Vector& row_locations,
  const idx_t count) {
  if (!first_groups.IsFinal()) {
    return count;
  }
  const auto rows = FlatVector::GetData<data_ptr_t>(row_locations);
  const auto hash_offset = layout.GetOffsets()[layout.ColumnCount() - 1];
  std::array<hash_t, STANDARD_VECTOR_SIZE> hashes;
  for (idx_t i = 0; i < count; i++) {
    hashes[i] = Load<hash_t>(rows[i] + hash_offset);
  }
  return first_groups.SelectKnown(std::span(hashes).first(count), bound_sel);
}

void RadixHTLocalSourceState::Finalize(RadixHTGlobalSinkState& sink,
                                       RadixHTGlobalSourceState& gstate) {
  D_ASSERT(task == RadixHTSourceTaskType::FINALIZE);
  D_ASSERT(scan_status != RadixHTScanStatus::IN_PROGRESS);
  auto& partition = *sink.partitions[task_idx];
  const six::Scope scope{
    "merge",
    partition.data ? static_cast<int64_t>(partition.data->Count()) : 0};
  static const bool turns = std::getenv("SIX_TURN") != nullptr;
  if (turns && partition.data) {
    auto& segments = SegmentsOf(*partition.data);
    std::rotate(segments.begin(),
                segments.begin() +
                  task_idx * segments.size() / sink.partitions.size(),
                segments.end());
  }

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
  if (sink.radix_ht.StoresHashOnly()) {
    if (!different_hashes) {
      different_hashes = std::make_unique<DifferentHashes>(gstate.context);
    }
    partition.group_count += different_hashes->Count(
      *partition.data, scan_state, radix_bits, max_slice_bits,
      sink.radix_ht.ReadsValues(), partition.combine_chunk_count,
      partition.combined_chunks);
    partition.data->Reset();
  } else if (in_place && sink.Pruning()) {
    CombinePruned(sink, gstate, partition, radix_bits, max_slice_bits);
  } else {
    const auto slice_bits =
      imports_states ? 0
                     : GroupedAggregateHashTable::PartitionChunks::SliceBits(
                         sink.radix_ht.GetLayout(), partition.data->Count(),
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
        const auto kept = DropBeyondBound(sink, chunks, partition.alive);
        if (kept != 0) {
          ht->CombineRows(chunks.Collection(), chunks.RowLocations(),
                          kept == chunks.Count()
                            ? *FlatVector::IncrementalSelectionVector()
                            : bound_sel,
                          kept, partition.alive, chunks.Offset());
        }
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
  } else if (ht) {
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
    selects_rows = partition.combined_in_place || sink.CutsGroups();
    gstate.started_rows.fetch_add(partition.group_count,
                                  std::memory_order_relaxed);
    gstate.started_partitions.fetch_add(1, std::memory_order_relaxed);
    ranked = sink.rank && sink.rank->DropsMost(partition.group_count,
                                               sink.partitions.size());
    notes_amounts = !ranked && sink.rank &&
                    partition.group_count > sink.rank->limit && sink.Pruning();
    if (ranked) {
      SelectRanked(sink, gstate, partition);
    } else {
      data_collection.InitializeScan(
        scan_state, selects_rows ? std::vector<column_t>() : gstate.column_ids,
        TupleDataPinProperties::DESTROY_AFTER_DONE);
    }
  }
  if (sink.radix_ht.StoresHashOnly()) {
    ScanHashes(sink, gstate, partition, chunk);
    return;
  }
  if (ranked) {
    ScanRanked(sink, gstate, partition, chunk);
    return;
  }

  const auto destroys_states = layout.HasDestructor();
  idx_t kept = 0;
  while (kept == 0) {
    auto& scanned = selects_rows ? location_chunk : scan_chunk;
    if (!data_collection.Scan(scan_state, scanned)) {
      if (notes_amounts) {
        PublishFloor(*sink.pruning);
      }
      EndScan(sink, gstate, partition);
      return;
    }
    std::reference_wrapper<Vector> rows = scan_state.chunk_state.row_locations;
    auto count = scanned.size();
    if (partition.combined_in_place) {
      const auto alive_count = GroupedAggregateHashTable::SelectAlive(
        partition.alive, scan_row_offset,
        FlatVector::GetData<data_ptr_t>(rows.get()), count,
        FlatVector::GetDataMutable<data_ptr_t>(alive_row_locations));
      FlatVector::SetSize(alive_row_locations, alive_count);
      rows = alive_row_locations;
      scan_row_offset += count;
      count = alive_count;
    }
    gstate.scanned_rows.fetch_add(count, std::memory_order_relaxed);
    if (notes_amounts) {
      NoteAmounts(*sink.pruning, FlatVector::GetData<data_ptr_t>(rows.get()),
                  count);
    }
    kept = selects_rows
             ? GatherGroupsOfLimit(sink, gstate, partition, rows, count)
             : count;
    if (kept != 0) {
      RowOperations::FinalizeStates(
        row_state, layout, kept == count ? rows.get() : kept_row_locations,
        scan_chunk, gstate.column_ids.size());
    }
    if (destroys_states) {
      RowOperations::DestroyStates(row_state, layout, rows);
      partition.destroyed_chunks++;
      partition.destroyed_rows = scan_row_offset;
    }
  }
  sink.radix_ht.PopulateOutput(scan_chunk, chunk);
}

void RadixHTLocalSourceState::ScanHashes(RadixHTGlobalSinkState& sink,
                                         RadixHTGlobalSourceState& gstate,
                                         AggregatePartition& partition,
                                         DataChunk& chunk) {
  const auto rows_left = partition.group_count - scan_row_offset;
  if (rows_left == 0) {
    EndScan(sink, gstate, partition);
    return;
  }
  const auto returns_null =
    sink.has_null_group && task_idx == 0 && scan_row_offset == 0;
  auto count =
    returns_null ? 1 : std::min<idx_t>(STANDARD_VECTOR_SIZE, rows_left);
  scan_chunk.Reset();
  if (returns_null || !sink.radix_ht.ReadsValues()) {
    for (auto& group : scan_chunk.data) {
      std::fill_n(FlatVector::GetDataMutable(group),
                  GetTypeIdSize(group.GetType().InternalType()), data_t(0));
      group.SetVectorType(VectorType::CONSTANT_VECTOR);
      ConstantVector::SetNull(group, returns_null);
    }
  } else if (partition.data->Count() != 0) {
    if (hash_chunk.ColumnCount() == 0) {
      partition.data->InitializeScanChunk(scan_state, hash_chunk);
    }
    partition.data->Scan(scan_state, hash_chunk);
    count = hash_chunk.size();
    VectorOperations::Unhash(FlatVector::GetData<hash_t>(hash_chunk.data[0]),
                             count, scan_chunk.data[0]);
  } else {
    VectorOperations::Unhash(different_hashes->TakeKept(count), count,
                             scan_chunk.data[0]);
  }
  scan_chunk.SetChildCardinality(count);
  scan_row_offset += count;
  gstate.scanned_rows.fetch_add(count, std::memory_order_relaxed);
  sink.radix_ht.PopulateOutput(scan_chunk, chunk);
}

idx_t RadixHTLocalSourceState::GatherGroupsOfLimit(
  RadixHTGlobalSinkState& sink, RadixHTGlobalSourceState& gstate,
  AggregatePartition& partition, Vector& rows, const idx_t count) {
  if (count == 0) {
    return 0;
  }
  auto& data_collection = *partition.data;
  auto kept = count;
  if (sink.first_groups) {
    kept = SelectFirstGroups(*sink.first_groups, rows, count);
  } else if (sink.group_bound && !partition.combined_in_place) {
    kept = BoundFilter(sink).Select(data_collection, rows, count, bound_sel);
  }
  if (kept == 0) {
    return 0;
  }
  if (kept != count) {
    const auto locations = FlatVector::GetData<data_ptr_t>(rows);
    auto* const kept_locations =
      FlatVector::GetDataMutable<data_ptr_t>(kept_row_locations);
    for (idx_t i = 0; i < kept; i++) {
      kept_locations[i] = locations[bound_sel.get_index(i)];
    }
    FlatVector::SetSize(kept_row_locations, kept);
  }
  const auto& all = *FlatVector::IncrementalSelectionVector();
  scan_chunk.Reset();
  data_collection.Gather(kept == count ? rows : kept_row_locations, all, kept,
                         gstate.column_ids, scan_chunk, all,
                         alive_cast_vectors);
  scan_chunk.SetChildCardinality(kept);
  return kept;
}

void RadixHTLocalSourceState::EndScan(RadixHTGlobalSinkState& sink,
                                      RadixHTGlobalSourceState& gstate,
                                      AggregatePartition& partition) {
  partition.data->Reset();
  partition.allocator.reset();
  partition.import_allocator.reset();
  scan_status = RadixHTScanStatus::DONE;
  const absl::MutexLock guard{sink.lock};
  if (++gstate.task_done == sink.partitions.size()) {
    gstate.finished = true;
  }
}

void RadixHTLocalSourceState::RankRows(const GroupRank& rank,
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
  source.chunk.data.back().Reference(rows);
  source.chunk.SetChildCardinality(count);
  const auto kept =
    source.filter.Select(rank.boundary, source.chunk, false, source.sel);
  if (kept == 0) {
    return;
  }
  if (kept != count) {
    source.chunk.Slice(source.sel, kept);
  }
  source.top.Add(source.chunk, source.chunk);
}

void RadixHTLocalSourceState::NoteAmounts(GroupPruning& pruning,
                                          const data_ptr_t rows[],
                                          const idx_t count) {
  const auto noted = top_amounts.size();
  top_amounts.resize(noted + count);
  pruning.ReadAmounts(rows, count, top_amounts.data() + noted,
                      std::numeric_limits<int64_t>::min());
  if (top_amounts.size() >= 2 * pruning.limit) {
    PublishFloor(pruning);
  }
}

void RadixHTLocalSourceState::PublishFloor(GroupPruning& pruning) {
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
    rank_source =
      std::make_unique<GroupRankSource>(BufferAllocator::Get(gstate.context),
                                        rank, layout, sink.number_of_threads);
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
      NoteAmounts(*sink.pruning, source.rows.data(), source.rows.size());
      PublishFloor(*sink.pruning);
      return;
    }
  }
  source.top.Clear();
  auto& data_collection = *partition.data;
  if (offered) {
    const auto candidate_rows = candidates->Rows();
    for (idx_t offset = 0; offset < candidate_count;
         offset += STANDARD_VECTOR_SIZE) {
      const auto count =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, candidate_count - offset);
      Vector candidate_vector(LogicalType::POINTER,
                              data_ptr_cast(candidate_rows + offset), count);
      RankRows(rank, data_collection, candidate_vector, count);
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
      RankRows(rank, data_collection, rows.get(), alive_count);
    }
  }
  source.rows = irs::SortedPointers(rank.keyed_rows, source.top);
  if (auto pruning = sink.Pruning()) {
    NoteAmounts(*pruning, source.rows.data(), source.rows.size());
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
                                layout.ColumnCount() - 1);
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
        const auto state_size =
          aggr.Function().GetStateSize(aggr.BindInfo().get());
        auto aggr_state = std::make_unique_for_overwrite<data_t[]>(state_size);
        Vector state_vector(LogicalType::POINTER, 1);
        SetStateAddresses(state_vector, aggr_state.get(), state_size, 1);
        const AggregateStates states(aggr.Function(), aggr.BindInfo().get(),
                                     state_vector, 1, allocator);

        AggregateFinalizeInputData aggr_input_data(aggr, allocator);
        auto& agg_result = chunk.data[null_groups.size() + i];
        aggr.Function().GetStateFinalizeCallback()(
          state_vector, aggr_input_data, agg_result, 1, 0);
        FlatVector::SetSize(agg_result, count_t(1));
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
