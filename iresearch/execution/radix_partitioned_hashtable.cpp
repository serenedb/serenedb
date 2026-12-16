#include "iresearch/execution/radix_partitioned_hashtable.hpp"

#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/enums/debug_verification_mode.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/tuple_data_collection.hpp"
#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/aggregate_state_spilling.hpp"
#include "iresearch/execution/executor.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/aggregate/group_limit_bound.hpp"
#include "iresearch/execution/operator/aggregate/group_sort_keys.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "pdqsort.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

RadixPartitionedHashTable::RadixPartitionedHashTable(GroupingSet &grouping_set_p, const GroupedAggregateData &op_p,
                                                     TupleDataValidityType group_validity_p)
    : GroupingSetTable(grouping_set_p, op_p, group_validity_p) {
}

void RadixPartitionedHashTable::AddParams(InsertionOrderPreservingMap<std::string> &result) const {
	if (op.group_limit.limit.IsValid()) {
		result["Group Limit"] = absl::StrCat(op.group_limit.limit.GetIndex());
	}
	if (op.minimum_count_aggregate.IsValid()) {
		result["Minimum Count"] = absl::StrCat(op.minimum_count);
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
	READY_TO_SCAN = 2
};

struct AggregatePartition : StateWithBlockableTasks {
	explicit AggregatePartition(std::unique_ptr<TupleDataCollection> data_p)
	    : state(AggregatePartitionState::READY_TO_FINALIZE), data(std::move(data_p)) {
	}

	AggregatePartitionState state;
	bool combined_in_place = false;
	std::atomic<bool> finalized {false};

	std::unique_ptr<TupleDataCollection> data;
	ValidityMask alive;
	idx_t group_count = 0;
	idx_t destroyed_chunks = 0;
	idx_t destroyed_rows = 0;
	//! Data of this partition whose aggregate states were exported to spillable storage
	std::unique_ptr<ColumnDataCollection> exported_data;
	//! When states spill, each partition holds its own arenas, released once the partition is scanned
	std::shared_ptr<ArenaAllocator> allocator;
	//! Arena holding the imported states (combining may steal from them, so it must live as long)
	std::shared_ptr<ArenaAllocator> import_allocator;
	//! Combine progress of this partition
	std::atomic<idx_t> combine_chunk_count {0};
	std::atomic<idx_t> combined_chunks {0};

	double GetCombineProgress() const {
		if (finalized.load(std::memory_order_relaxed)) {
			return 1;
		}
		auto chunk_count = combine_chunk_count.load(std::memory_order_relaxed);
		if (chunk_count == 0) {
			return 0;
		}
		auto combined = MinValue<idx_t>(combined_chunks.load(std::memory_order_relaxed), chunk_count);
		return static_cast<double>(combined) / static_cast<double>(chunk_count);
	}
};

class RadixHTGlobalSinkState;

//! How aggregate state spilling and native row combining are allowed to interleave
enum class SpillPhase {
	//! Rows may still be combined natively, and the exported width may still grow beyond it
	NATIVE_ALLOWED,
	//! The exported width grew beyond the native width: every combine must export its rows
	EXPORTED_ONLY,
	//! Rows were combined natively: the exported width can no longer grow beyond the native width
	NATIVE_COMBINE_STARTED
};

struct RadixHTConfig {
public:
	explicit RadixHTConfig(RadixHTGlobalSinkState &sink);

	void Reset();
	void SetRadixBits(const idx_t &radix_bits_p);
	bool SetRadixBitsToExternal();
	idx_t GetRadixBits() const;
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
	RadixHTGlobalSinkState &sink;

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
	//! Maximum Sink radix bits (set based on number of threads, if not external)
	idx_t maximum_sink_radix_bits;

	//! Thresholds at which we reduce the sink radix bits
	//! This needed to reduce cache misses when we have very wide rows
	static constexpr idx_t ROW_WIDTH_THRESHOLD_ONE = 32;
	static constexpr idx_t ROW_WIDTH_THRESHOLD_TWO = 64;

public:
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
	static constexpr idx_t EXPORTED_STATE_MEMORY_MULTIPLIER = 2;
};

struct GroupRank {
	struct Column {
		bool aggregate;
		idx_t index;
	};

	GroupRank(const RadixPartitionedHashTable &radix_ht, const GroupLimit &group_limit);

	static std::unique_ptr<GroupRank> TryCreate(const RadixPartitionedHashTable &radix_ht);

	idx_t limit;
	std::vector<Column> columns;
	std::vector<column_t> group_columns;
	std::vector<LogicalType> types;
	std::vector<OrderModifiers> order;
	idx_t key_width;
	SortKeyBoundary boundary;
};

struct CountPruning {
	CountPruning(idx_t count_offset_p, idx_t limit_p, int64_t minimum_p, bool strict_p)
	    : count_offset(count_offset_p), limit(limit_p), minimum(minimum_p), strict(strict_p), floor(minimum_p) {
	}

	static std::unique_ptr<CountPruning> TryCreate(const RadixPartitionedHashTable &radix_ht, optional_ptr<GroupRank> rank);

	void Reset() {
		floor = minimum;
	}

	const idx_t count_offset;
	const idx_t limit;
	const int64_t minimum;
	const bool strict;
	std::atomic<int64_t> floor;
};

static LogicalType GroupRankType(const RadixPartitionedHashTable &radix_ht, idx_t column) {
	const auto group_count = radix_ht.op.GroupCount();
	return column < group_count ? radix_ht.group_types[column]
	                            : radix_ht.op.aggregate_return_types[column - group_count];
}

GroupRank::GroupRank(const RadixPartitionedHashTable &radix_ht, const GroupLimit &group_limit)
    : limit(group_limit.limit.GetIndex()), order(group_limit.order),
      boundary(GroupRankType(radix_ht, group_limit.columns[0]), group_limit.order[0], nullptr) {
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
	key_width = ConstantSortKeyWidth(types);
}

std::unique_ptr<GroupRank> GroupRank::TryCreate(const RadixPartitionedHashTable &radix_ht) {
	auto &group_limit = radix_ht.op.group_limit;
	if (!group_limit.RanksByAggregate(radix_ht.op.GroupCount())) {
		return nullptr;
	}
	D_ASSERT(group_limit.limit.IsValid() && group_limit.limit.GetIndex() != 0);
	return std::make_unique<GroupRank>(radix_ht, group_limit);
}

std::unique_ptr<CountPruning> CountPruning::TryCreate(const RadixPartitionedHashTable &radix_ht,
                                                 optional_ptr<GroupRank> rank) {
	const auto &layout = radix_ht.GetLayout();
	const auto &data = radix_ht.op;
	if (!rank) {
		if (!data.minimum_count_aggregate.IsValid()) {
			return nullptr;
		}
		const auto count_offset = layout.GetOffsets()[layout.ColumnCount() + data.minimum_count_aggregate.GetIndex()];
		return std::make_unique<CountPruning>(count_offset, 0, data.minimum_count, false);
	}
	const auto &first = rank->columns[0];
	if (!first.aggregate || rank->order[0].order_type != OrderType::DESCENDING) {
		return nullptr;
	}
	for (idx_t i = 1; i < rank->columns.size(); i++) {
		if (rank->columns[i].aggregate) {
			return nullptr;
		}
	}
	const auto &name = layout.GetAggregates()[first.index].function.GetName();
	if (name != CountStarFun::Name && name != CountFun::Name) {
		return nullptr;
	}
	return std::make_unique<CountPruning>(layout.GetOffsets()[layout.ColumnCount() + first.index], rank->limit,
	                                      NumericLimits<int64_t>::Minimum(), rank->columns.size() == 1);
}

static idx_t KeepCounted(const data_ptr_t rows[], idx_t count, idx_t count_offset, int64_t minimum, data_ptr_t kept[]) {
	idx_t kept_count = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto row = rows[i];
		kept[kept_count] = row;
		kept_count += Load<int64_t>(row + count_offset) >= minimum;
	}
	return kept_count;
}

static int64_t NthLargestCount(const CountPruning &pruning, const data_ptr_t group_rows[], const idx_t count,
                               int64_t counts[]) {
	D_ASSERT(count >= pruning.limit);
	for (idx_t i = 0; i < count; i++) {
		counts[i] = Load<int64_t>(group_rows[i] + pruning.count_offset);
	}
	const auto nth = counts + pruning.limit - 1;
	duckdb_pdqsort::nth_element_branchless(counts, nth, counts + count, std::greater<int64_t>());
	return *nth;
}

static void RaiseFloorFromTable(CountPruning &pruning, const GroupedAggregateHashTable &ht) {
	static constexpr idx_t SAMPLED_GROUPS = 65536;
	const auto sampled = MinValue<idx_t>(ht.Count(), SAMPLED_GROUPS);
	if (sampled < pruning.limit) {
		return;
	}
	auto group_rows = std::make_unique_for_overwrite<data_ptr_t[]>(sampled);
	const auto found = ht.GroupRows(group_rows.get(), sampled);
	if (found < pruning.limit) {
		return;
	}
	auto counts = std::make_unique_for_overwrite<int64_t[]>(found);
	const auto floor = NthLargestCount(pruning, group_rows.get(), found, counts.get()) - int64_t(pruning.strict);
	AtomicMax(pruning.floor, floor, std::memory_order_relaxed);
}

class TopCandidates {
public:
	explicit TopCandidates(CountPruning &pruning_p) : pruning(pruning_p) {
	}

	void Reset(idx_t partition_rows);
	void Offer(const data_ptr_t group_rows[], const data_ptr_t row_locations[], idx_t count);
	bool GaveUp() const {
		return gave_up;
	}
	void Refresh() {
		if (!gave_up && row_count >= pruning.limit) {
			Shrink();
		}
	}
	idx_t Finish();
	data_ptr_t *Rows() {
		return rows.get();
	}

private:
	idx_t FirstCompaction() const {
		return MaxValue<idx_t>(4 * pruning.limit, 2 * STANDARD_VECTOR_SIZE);
	}
	void Compact();
	void Shrink();

	CountPruning &pruning;
	idx_t maximum = 0;
	idx_t capacity = 0;
	std::unique_ptr<data_ptr_t[]> rows;
	std::unique_ptr<int64_t[]> counts;
	idx_t row_count = 0;
	idx_t retained = 0;
	idx_t next_compaction = 0;
	bool filtering = false;
	bool distinct = true;
	bool gave_up = false;
};

void TopCandidates::Reset(idx_t partition_rows) {
	maximum = MaxValue<idx_t>(MaxValue<idx_t>(8 * pruning.limit, 2 * STANDARD_VECTOR_SIZE), partition_rows / 16);
	const auto needed = MinValue<idx_t>(2 * maximum, partition_rows) + STANDARD_VECTOR_SIZE;
	if (needed > capacity) {
		capacity = needed;
		rows = std::make_unique_for_overwrite<data_ptr_t[]>(capacity);
		counts = std::make_unique_for_overwrite<int64_t[]>(capacity);
	}
	row_count = 0;
	retained = 0;
	next_compaction = FirstCompaction();
	filtering = false;
	distinct = true;
	gave_up = false;
}

void TopCandidates::Offer(const data_ptr_t group_rows[], const data_ptr_t row_locations[], idx_t count) {
	if (gave_up) {
		return;
	}
	D_ASSERT(row_count + count <= capacity);
	const auto out = rows.get() + row_count;
	idx_t offered = 0;
	if (filtering) {
		const auto minimum =
		    pruning.floor.load(std::memory_order_relaxed) + (pruning.strict && retained >= pruning.limit);
		offered = KeepCounted(group_rows, count, pruning.count_offset, minimum, out);
		distinct = distinct && offered == 0;
	} else {
		for (idx_t i = 0; i < count; i++) {
			const auto row = group_rows[i];
			out[offered] = row;
			offered += row == row_locations[i];
		}
	}
	row_count += offered;
	if (row_count >= next_compaction) {
		Shrink();
	}
}

void TopCandidates::Shrink() {
	Compact();
	if (row_count > maximum) {
		gave_up = true;
		row_count = 0;
		return;
	}
	next_compaction = MaxValue<idx_t>(2 * row_count, FirstCompaction());
}

void TopCandidates::Compact() {
	const auto begin = rows.get();
	auto count = row_count;
	if (!distinct) {
		duckdb_pdqsort::pdqsort_branchless(begin, begin + count);
		count = NumericCast<idx_t>(std::ranges::unique(begin, begin + count).begin() - begin);
		distinct = true;
	}
	if (count >= pruning.limit) {
		AtomicMax(pruning.floor, NthLargestCount(pruning, begin, count, counts.get()), std::memory_order_relaxed);
	}
	const auto floor = pruning.floor.load(std::memory_order_relaxed);
	const auto minimum = floor + pruning.strict;
	retained = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto row = begin[i];
		begin[i] = begin[retained];
		begin[retained] = row;
		retained += Load<int64_t>(row + pruning.count_offset) >= minimum;
	}
	for (idx_t i = retained; pruning.strict && i < count && retained < pruning.limit; i++) {
		const auto row = begin[i];
		begin[retained] = row;
		retained += Load<int64_t>(row + pruning.count_offset) == floor;
	}
	row_count = retained;
	filtering = true;
}

idx_t TopCandidates::Finish() {
	D_ASSERT(!gave_up);
	Compact();
	return row_count;
}

class CountBins final : public GroupedAggregateHashTable::RowFilter {
public:
	CountBins(CountPruning &pruning_p, idx_t hash_offset_p) : pruning(pruning_p), hash_offset(hash_offset_p) {
	}

	bool Prunes(idx_t row_count, double mean_count) const {
		return double(Threshold()) * double(BinCount(row_count)) > mean_count * double(row_count);
	}
	idx_t KeptRows(idx_t row_count) const;
	void Reset(idx_t row_count) final;
	void ResetPositional(idx_t row_count);
	void Add(const data_ptr_t rows[], idx_t count) final;
	void Split(optional_idx position, const data_ptr_t rows[], idx_t count, sel_t merge[], idx_t &merge_count,
	           sel_t drop[], idx_t &drop_count) final;

private:
	static constexpr idx_t ROWS_PER_BIN = 16;
	static constexpr idx_t MINIMUM_BITS = 6;
	static constexpr idx_t MAXIMUM_BITS = 16;

	template <bool POSITIONAL>
	void AddRows(const data_ptr_t rows[], idx_t count);

	static idx_t BinCount(idx_t row_count) {
		idx_t bits = MINIMUM_BITS;
		while (bits < MAXIMUM_BITS && (ROWS_PER_BIN << bits) < row_count) {
			bits++;
		}
		return idx_t(1) << bits;
	}
	uint32_t Threshold() const {
		return uint32_t(std::clamp<int64_t>(pruning.floor.load(std::memory_order_relaxed), 0,
		                                    NumericLimits<uint32_t>::Maximum()));
	}

	CountPruning &pruning;
	const idx_t hash_offset;
	std::vector<uint32_t> bounds;
	hash_t mask = 0;
	std::unique_ptr<uint32_t[]> row_bins;
	idx_t row_bins_capacity = 0;
	idx_t positions = 0;
	bool positional = false;
};

void CountBins::Reset(const idx_t row_count) {
	const auto bin_count = BinCount(row_count);
	mask = bin_count - 1;
	bounds.assign(bin_count, 0);
	positional = false;
	positions = 0;
}

void CountBins::ResetPositional(const idx_t row_count) {
	Reset(row_count);
	positional = true;
	if (row_count > row_bins_capacity) {
		row_bins_capacity = row_count;
		row_bins = std::make_unique_for_overwrite<uint32_t[]>(row_bins_capacity);
	}
}

idx_t CountBins::KeptRows(const idx_t row_count) const {
	const auto threshold = Threshold();
	const auto bin_count = mask + 1;
	idx_t kept = 0;
	for (idx_t bin = 0; bin < bin_count; bin++) {
		kept += bounds[bin] >= threshold;
	}
	return (row_count * kept + bin_count - 1) / bin_count;
}

template <bool POSITIONAL>
void CountBins::AddRows(const data_ptr_t rows[], const idx_t count) {
	const auto count_offset = pruning.count_offset;
	const auto bin_bounds = bounds.data();
	const auto bins_of_rows = row_bins.get() + positions;
	for (idx_t i = 0; i < count; i++) {
		const auto row = rows[i];
		const auto bin = uint32_t(Load<hash_t>(row + hash_offset) & mask);
		auto &bound = bin_bounds[bin];
		bound = uint32_t(MinValue<uint64_t>(uint64_t(bound) + uint64_t(Load<int64_t>(row + count_offset)),
		                                    NumericLimits<uint32_t>::Maximum()));
		if constexpr (POSITIONAL) {
			bins_of_rows[i] = bin;
		}
	}
	if constexpr (POSITIONAL) {
		positions += count;
	}
}

void CountBins::Add(const data_ptr_t rows[], const idx_t count) {
	if (positional) {
		AddRows<true>(rows, count);
	} else {
		AddRows<false>(rows, count);
	}
}

template <class BIN_OF>
static void SplitByBins(const uint32_t bin_bounds[], const uint32_t threshold, const idx_t count, BIN_OF &&bin_of,
                        sel_t merge[], idx_t &merge_count, sel_t drop[], idx_t &drop_count) {
	idx_t merged = 0;
	idx_t dropped = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto keep = bin_bounds[bin_of(i)] >= threshold;
		merge[merged] = sel_t(i);
		merged += keep;
		drop[dropped] = sel_t(i);
		dropped += !keep;
	}
	merge_count = merged;
	drop_count = dropped;
}

void CountBins::Split(const optional_idx position, const data_ptr_t rows[], const idx_t count, sel_t merge[],
                      idx_t &merge_count, sel_t drop[], idx_t &drop_count) {
	if (positional && position.IsValid()) {
		D_ASSERT(position.GetIndex() + count <= positions);
		const auto bins_of_rows = row_bins.get() + position.GetIndex();
		SplitByBins(
		    bounds.data(), Threshold(), count, [&](const idx_t i) { return bins_of_rows[i]; }, merge, merge_count,
		    drop, drop_count);
		return;
	}
	SplitByBins(
	    bounds.data(), Threshold(), count, [&](const idx_t i) { return Load<hash_t>(rows[i] + hash_offset) & mask; },
	    merge, merge_count, drop, drop_count);
}

class RadixHTGlobalSinkState : public GlobalSinkState {
public:
	RadixHTGlobalSinkState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);

	//! Destroys aggregate states (if multi-scan)
	~RadixHTGlobalSinkState() override;
	void Destroy();

public:
	idx_t GetThreadLimit() const {
		return temporary_memory_state->GetReservation() / number_of_threads / 10 * 8;
	}
	idx_t MinimumReservation() const;
	std::unique_ptr<PartitionedTupleData> TakeSpareData(idx_t radix_bits);
	void RecycleData() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);

public:
	ClientContext &context;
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
	//! If any thread has called combine
	std::atomic<bool> any_combined;
	//! If any thread has called ht.Abandon() during Sink (meaning uncombined_data may have duplicates)
	std::atomic<bool> any_abandoned;
	//! Whether we've called Finalize
	bool finalized;
	//! Whether we are doing an external aggregation
	std::atomic<bool> external;

	//! The radix HT
	const RadixPartitionedHashTable &radix_ht;
	//! Config for partitioning
	RadixHTConfig config;

	//! Uncombined partitioned data that will be put into the AggregatePartitions
	std::unique_ptr<PartitionedTupleData> uncombined_data;
	//! The spill metadata of the aggregate layout, set if the states can spill
	std::unique_ptr<AggregateStateSpillPlan> spill_plan;
	bool keep_generations;
	//! Pin properties when scanning
	TupleDataPinProperties scan_pin_properties;
	std::atomic<bool> frozen {false};
	//! Synchronizes the transition to exported-only aggregation with concurrent combines
	SpillPhase spill_phase ABSL_GUARDED_BY(lock);
	//! Uncombined exported data, aligned one-to-one with the partitions of uncombined_data
	std::vector<std::unique_ptr<ColumnDataCollection>> uncombined_exported_data;
	std::vector<std::unique_ptr<PartitionedTupleData>> local_data;
	std::vector<std::unique_ptr<PartitionedTupleData>> spare_data ABSL_GUARDED_BY(lock);
	//! Allocators used during the Sink/Finalize
	std::vector<std::shared_ptr<ArenaAllocator>> stored_allocators;
	idx_t stored_allocators_size;

	//! Partitions that are finalized during GetData
	std::vector<std::unique_ptr<AggregatePartition>> partitions;
	//! For keeping track of progress
	std::atomic<idx_t> finalize_done;

	//! Total count before combining
	idx_t count_before_combining;
	idx_t sink_rows = 0;
	//! Maximum partition size if all unique
	idx_t max_partition_size;

	absl::Mutex admission_lock;
	std::unique_ptr<GroupedAggregateHashTable> admitted ABSL_GUARDED_BY(admission_lock);
	std::atomic<const GroupedAggregateHashTable *> full_admitted {nullptr};
	std::unique_ptr<GroupLimitBound> group_bound;
	std::unique_ptr<GroupRank> rank;
	std::unique_ptr<CountPruning> pruning;
};

RadixHTGlobalSinkState::RadixHTGlobalSinkState(ClientContext &context_p, const RadixPartitionedHashTable &radix_ht_p)
    : context(context_p), temporary_memory_state(TemporaryMemoryManager::Get(context).Register(context)),
      active_threads(0), number_of_threads(TaskScheduler::QueryThreads(context)),
      memory_limit(BufferManager::GetBufferManager(context).GetOperatorMemoryLimit()),
      block_alloc_size(BufferManager::GetBufferManager(context).GetBlockAllocSize()), any_combined(false),
      any_abandoned(false), finalized(false), external(false), radix_ht(radix_ht_p), config(*this),
      scan_pin_properties(TupleDataPinProperties::DESTROY_AFTER_DONE), stored_allocators_size(0), finalize_done(0),
      count_before_combining(0), max_partition_size(0) {
	spill_plan = AggregateStateSpilling::TryCreateSpillPlan(radix_ht.GetLayout());
	keep_generations = !spill_plan;
	spill_phase = SpillPhase::NATIVE_ALLOWED;
	local_data.reserve(number_of_threads);
	stored_allocators.reserve(number_of_threads);
	if (radix_ht.grouping_set.size() == radix_ht.op.GroupCount()) {
		group_bound = GroupLimitBound::TryCreate(radix_ht.group_types, radix_ht.op.group_limit);
		rank = GroupRank::TryCreate(radix_ht);
		pruning = CountPruning::TryCreate(radix_ht, rank.get());
	}

	minimum_reservation = MinimumReservation();
	temporary_memory_state->SetMinimumReservation(minimum_reservation);
	temporary_memory_state->SetRemainingSizeAndUpdateReservation(context, minimum_reservation);
}

idx_t RadixHTGlobalSinkState::MinimumReservation() const {
	auto tuples_per_block = block_alloc_size / radix_ht.GetLayout().GetRowWidth();
	idx_t ht_count =
	    LossyNumericCast<idx_t>(static_cast<double>(config.sink_capacity) / GroupedAggregateHashTable::LOAD_FACTOR);
	auto num_partitions = RadixPartitioning::NumberOfPartitions(config.GetMaximumSinkRadixBits());
	auto count_per_partition = ht_count / num_partitions;
	auto blocks_per_partition = (count_per_partition + tuples_per_block) / tuples_per_block;
	if (!radix_ht.GetLayout().AllConstant()) {
		blocks_per_partition += 1;
	}
	auto ht_size = num_partitions * blocks_per_partition * block_alloc_size + config.sink_capacity * sizeof(ht_entry_t);
	return number_of_threads * ht_size;
}

std::unique_ptr<PartitionedTupleData> RadixHTGlobalSinkState::TakeSpareData(idx_t radix_bits) {
	const auto partition_count = RadixPartitioning::NumberOfPartitions(radix_bits);
	const absl::MutexLock guard {lock};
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
	for (auto &data : local_data) {
		if (data) {
			data->Reset();
			spare_data.push_back(std::move(data));
		}
	}
	local_data.clear();
	auto recyclable = uncombined_data && uncombined_data->PartitionCount() == partitions.size();
	for (idx_t i = 0; recyclable && i < partitions.size(); i++) {
		recyclable = !uncombined_data->GetPartitions()[i] && partitions[i]->data;
	}
	if (recyclable) {
		auto &collections = uncombined_data->GetPartitions();
		for (idx_t i = 0; i < partitions.size(); i++) {
			collections[i] = std::move(partitions[i]->data);
		}
		uncombined_data->Reset();
		spare_data.push_back(std::move(uncombined_data));
	}
	uncombined_data.reset();
	partitions.clear();
}

RadixHTGlobalSinkState::~RadixHTGlobalSinkState() {
	Destroy();
}

void RadixHTGlobalSinkState::Destroy() {
	const absl::MutexLock guard {lock};
	for (auto &data : local_data) {
		if (data) {
			GroupedAggregateHashTable::DestroyStates(*data);
		}
	}
	if (uncombined_data) {
		GroupedAggregateHashTable::DestroyStates(*uncombined_data);
	}
	for (auto &partition : partitions) {
		auto &data = partition->data;
		if (!data || data->Count() == 0 || !data->GetLayout().HasDestructor()) {
			continue;
		}
		ArenaAllocator allocator(Allocator::DefaultAllocator());
		RowOperationsState row_state(allocator);
		GroupedAggregateHashTable::DestroyStates(row_state, *data, partition->destroyed_chunks,
		                                         partition->destroyed_rows,
		                                         partition->combined_in_place ? &partition->alive : nullptr);
	}
}

RadixHTConfig::RadixHTConfig(RadixHTGlobalSinkState &sink_p)
    : sink(sink_p), row_width(sink.radix_ht.GetLayout().GetRowWidth()), sink_capacity(SinkCapacity()),
      sink_radix_bits(InitialSinkRadixBits()), maximum_sink_radix_bits(MaximumSinkRadixBits(row_width)) {
}

void RadixHTConfig::Reset() {
	sink_capacity = SinkCapacity();
	sink_radix_bits = InitialSinkRadixBits();
	maximum_sink_radix_bits = MaximumSinkRadixBits(row_width);
}

void RadixHTConfig::SetRadixBits(const idx_t &radix_bits_p) {
	const auto max_bits = MinValue(maximum_sink_radix_bits, ExternalRadixBits(true));
	SetRadixBitsInternal(MinValue(radix_bits_p, max_bits), false);
}

bool RadixHTConfig::SetRadixBitsToExternal() {
	SetRadixBitsInternal(ExternalRadixBits(true), true);
	return sink.external;
}

idx_t RadixHTConfig::GetRadixBits() const {
	return sink_radix_bits;
}

idx_t RadixHTConfig::GetMaximumSinkRadixBits() const {
	return maximum_sink_radix_bits;
}

void RadixHTConfig::SetRadixBitsInternal(const idx_t radix_bits_p, bool external) {
	if (sink_radix_bits > radix_bits_p || sink.any_combined) {
		return;
	}

	const absl::MutexLock guard {sink.lock};
	if (sink_radix_bits > radix_bits_p || sink.any_combined) {
		return;
	}

	if (external) {
		const auto partition_multiplier = RadixPartitioning::NumberOfPartitions(radix_bits_p) /
		                                  RadixPartitioning::NumberOfPartitions(sink_radix_bits);
		sink.minimum_reservation = sink.minimum_reservation * partition_multiplier;
		sink.external = true;
	}

	sink_radix_bits = radix_bits_p;
}

idx_t RadixHTConfig::InitialSinkRadixBits() const {
	return MinValue(RadixPartitioning::RadixBitsOfPowerOfTwo(NextPowerOfTwo(sink.number_of_threads)),
	                MAXIMUM_INITIAL_SINK_RADIX_BITS);
}

idx_t RadixHTConfig::ExternalRadixBits(const bool dynamic) const {
	// Going to many partitions is great for reducing memory usage during the GetData phase
	// However, we can't go to, e.g., 256 partitions when we have 8 threads and 200 MiB of memory
	// Because we'll have too many pages in memory to do the partitioning in the first place

	// Assume we can fill half of RAM with pages, and pessimistically assume 4 pages per partition
	const auto memory_limit = dynamic ? sink.temporary_memory_state->GetReservation() : sink.memory_limit / 2;
	const auto max_partitions = memory_limit / sink.number_of_threads / sink.block_alloc_size / 4;

	// Compute number of bits, rounded down, at least as much as initial bits
	const auto bits = MaxValue(RadixPartitioning::RadixBits(max_partitions) - 1, InitialSinkRadixBits());

	// Avoid returning 0 or underflowed bits
	if (max_partitions == 0 || bits == 0) {
		return 1;
	}

	// Capped by global maximum
	return MinValue(bits, MAXIMUM_FINAL_SINK_RADIX_BITS);
}

idx_t RadixHTConfig::MaximumSinkRadixBits(idx_t width) const {
	if (sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD) {
		return InitialSinkRadixBits(); // Don't repartition unless we go external
	}
	// If rows are very wide we have to reduce the number of partitions, otherwise cache misses get out of hand
	idx_t bits = DConstants::INVALID_INDEX;
	if (width >= ROW_WIDTH_THRESHOLD_TWO) {
		bits = MAXIMUM_FINAL_SINK_RADIX_BITS - 2;
	} else if (width >= ROW_WIDTH_THRESHOLD_ONE) {
		bits = MAXIMUM_FINAL_SINK_RADIX_BITS - 1;
	} else {
		bits = MAXIMUM_FINAL_SINK_RADIX_BITS;
	}
	// Capped by external radix bits
	return MinValue(bits, ExternalRadixBits(false));
}

idx_t RadixHTConfig::SinkRadixBitsTarget(const idx_t width) const {
	if (GetRadixBits() == InitialSinkRadixBits()) {
		return MaximumSinkRadixBits(width);
	}
	return MaximumSinkRadixBits(MaxValue(width, ROW_WIDTH_THRESHOLD_TWO));
}

idx_t RadixHTConfig::SinkCapacity() const {
	if (sink.number_of_threads <= GROW_STRATEGY_THREAD_THRESHOLD) {
		// Grow strategy, start off a bit bigger
		return 262144;
	}
	// Start off tiny, we can adapt with DecideAdaptation later
	return 32768;
}

class RadixHTLocalSinkState : public LocalSinkState {
public:
	RadixHTLocalSinkState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);
	~RadixHTLocalSinkState() override;
	void ResetForReuse(const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate);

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
	//! Whether this local state has already registered itself as active for the current iteration
	bool registered;
	//! Sink capacity for this thread
	idx_t local_sink_capacity;

	//! Data that is abandoned ends up here (only if we're doing external aggregation)
	std::unique_ptr<PartitionedTupleData> abandoned_data;
	//! Exported abandoned aggregate states, aligned one-to-one with the partitions of abandoned_data
	std::vector<std::unique_ptr<ColumnDataCollection>> abandoned_exported_data;
	std::vector<std::unique_ptr<PartitionedTupleData>> generations;
	idx_t generation_count = 0;

	std::unique_ptr<GroupedAggregateHashTable> admitted;
	std::unique_ptr<AggregateHTLookupState> lookup_state;
	std::unique_ptr<AggregateHTLookupState> full_lookup_state;
	SelectionVector admitted_sel {STANDARD_VECTOR_SIZE};
	AdmittedGroups admitted_groups;
	std::unique_ptr<GroupLimitBoundSink> bound;
};

RadixHTLocalSinkState::RadixHTLocalSinkState(ClientContext &, const RadixPartitionedHashTable &radix_ht)
    : adapted(false), registered(false), local_sink_capacity(DConstants::INVALID_INDEX) {
	// If there are no groups we create a fake group so everything has the same group
	group_chunk.InitializeEmpty(radix_ht.group_types);
	if (radix_ht.grouping_set.empty()) {
		group_chunk.data[0].Reference(Value::TINYINT(42), count_t(STANDARD_VECTOR_SIZE));
	}
}

RadixHTLocalSinkState::~RadixHTLocalSinkState() {
	if (abandoned_data) {
		GroupedAggregateHashTable::DestroyStates(*abandoned_data);
	}
	for (auto &generation : generations) {
		GroupedAggregateHashTable::DestroyStates(*generation);
	}
}

void RadixHTLocalSinkState::ResetForReuse(const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate) {
	group_chunk.Reset();
	if (radix_ht.grouping_set.empty()) {
		group_chunk.data[0].Reference(Value::TINYINT(42), count_t(STANDARD_VECTOR_SIZE));
	}
	registered = false;
	abandoned_data.reset();
	abandoned_exported_data.clear();
	generations.clear();
	generation_count = 0;
	admitted.reset();
	lookup_state.reset();
	full_lookup_state.reset();
	bound.reset();
	if (!ht) {
		adapted = false;
		local_sink_capacity = DConstants::INVALID_INDEX;
		return;
	}

	local_sink_capacity = MaxValue(gstate.config.sink_capacity, ht->Capacity());
	ht->ResetForNewIteration(gstate.config.GetRadixBits());
	if (gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
		ht->EnableHLL(true);
		adapted = false;
	} else {
		adapted = true;
	}
}

std::unique_ptr<GlobalSinkState> RadixPartitionedHashTable::GetGlobalSinkState(ClientContext &context) const {
	if (op.group_limit.filter) {
		op.group_limit.filter->Reset();
	}
	return std::make_unique<RadixHTGlobalSinkState>(context, *this);
}

std::unique_ptr<LocalSinkState> RadixPartitionedHashTable::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<RadixHTLocalSinkState>(context.client, *this);
}

void RadixPartitionedHashTable::ResetGlobalSinkState(ClientContext &context, GlobalSinkState &gstate_p,
                                                     idx_t thread_count) const {
	D_ASSERT(thread_count > 0);
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	gstate.Destroy();
	gstate.number_of_threads = thread_count;
	gstate.config.Reset();
	gstate.minimum_reservation = gstate.MinimumReservation();
	gstate.temporary_memory_state->SetMinimumReservation(gstate.minimum_reservation);
	gstate.temporary_memory_state->SetRemainingSizeAndUpdateReservation(context, gstate.minimum_reservation);
	gstate.finalized = false;
	gstate.external = false;
	gstate.active_threads = 0;
	gstate.any_combined = false;
	gstate.any_abandoned = false;
	gstate.uncombined_exported_data.clear();
	{
		const absl::MutexLock guard {gstate.lock};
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
		const absl::MutexLock guard {gstate.admission_lock};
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
	gstate.frozen = false;
}

void RadixPartitionedHashTable::ResetLocalSinkState(ExecutionContext &context, GlobalSinkState &gstate_p,
                                                    LocalSinkState &lstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	auto &lstate = lstate_p.Cast<RadixHTLocalSinkState>();
	lstate.ResetForReuse(*this, gstate);
}

void CopyGroups(GroupedAggregateHashTable &source, GroupedAggregateHashTable &target,
                const std::vector<LogicalType> &types) {
	AggregateHTScanState scan_state;
	source.InitializeScan(scan_state);
	DataChunk keys;
	keys.Initialize(Allocator::DefaultAllocator(), types);
	Vector addresses(LogicalType::POINTER);
	while (source.ScanGroups(scan_state, keys)) {
		if (keys.size() != 0) {
			target.FindOrCreateGroups(keys, addresses);
		}
	}
}

idx_t AdmitGroups(ClientContext &context, const RadixPartitionedHashTable &radix_ht, RadixHTGlobalSinkState &gstate,
                  RadixHTLocalSinkState &lstate, DataChunk &groups) {
	if (!lstate.lookup_state) {
		lstate.lookup_state = std::make_unique<AggregateHTLookupState>();
		lstate.full_lookup_state = std::make_unique<AggregateHTLookupState>();
	}
	if (const auto full = gstate.full_admitted.load(std::memory_order_acquire)) {
		return full->LookupGroups(groups, *lstate.full_lookup_state, lstate.admitted_sel);
	}
	auto &allocator = BufferAllocator::Get(context);
	if (!lstate.admitted) {
		lstate.admitted =
		    std::make_unique<GroupedAggregateHashTable>(context, allocator, radix_ht.group_types, radix_ht.group_validity);
	}
	auto &local = *lstate.admitted;
	const auto found = local.LookupGroups(groups, *lstate.lookup_state, lstate.admitted_sel);
	if (found == groups.size()) {
		return found;
	}
	const auto limit = radix_ht.op.group_limit.limit.GetIndex();
	{
		const absl::MutexLock guard {gstate.admission_lock};
		if (!gstate.admitted) {
			gstate.admitted =
			    std::make_unique<GroupedAggregateHashTable>(context, allocator, radix_ht.group_types, radix_ht.group_validity);
		}
		auto &global = *gstate.admitted;
		if (global.Count() < limit) {
			bool is_found[STANDARD_VECTOR_SIZE] = {};
			for (idx_t i = 0; i < found; i++) {
				is_found[lstate.admitted_sel.get_index(i)] = true;
			}
			SelectionVector missing(STANDARD_VECTOR_SIZE);
			idx_t missing_count = 0;
			for (idx_t row = 0; row < groups.size(); row++) {
				if (!is_found[row]) {
					missing.set_index(missing_count++, row);
				}
			}
			DataChunk candidates;
			candidates.InitializeEmpty(radix_ht.group_types);
			Vector addresses(LogicalType::POINTER);
			if (global.Count() + missing_count <= limit) {
				candidates.Slice(groups, missing, missing_count);
				global.FindOrCreateGroups(candidates, addresses);
			} else {
				for (idx_t i = 0; i < missing_count && global.Count() < limit; i++) {
					SelectionVector row(1);
					row.set_index(0, missing.get_index(i));
					candidates.Slice(groups, row, 1);
					global.FindOrCreateGroups(candidates, addresses);
				}
			}
		}
		if (global.Count() >= limit) {
			gstate.full_admitted.store(&global, std::memory_order_release);
			return global.LookupGroups(groups, *lstate.full_lookup_state, lstate.admitted_sel);
		}
		CopyGroups(global, local, radix_ht.group_types);
	}
	return local.LookupGroups(groups, *lstate.lookup_state, lstate.admitted_sel);
}

void FreezeGroupBound(ClientContext &context, const RadixPartitionedHashTable &radix_ht,
                      RadixHTGlobalSinkState &gstate) {
	auto &bound = *gstate.group_bound;
	std::vector<string_t> keys;
	if (!bound.Freeze(keys)) {
		return;
	}
	auto &allocator = BufferAllocator::Get(context);
	DataChunk decoded;
	decoded.Initialize(allocator, bound.Types());
	DataChunk groups;
	groups.InitializeEmpty(radix_ht.group_types);
	Vector addresses(LogicalType::POINTER);
	const absl::MutexLock guard {gstate.admission_lock};
	gstate.admitted =
	    std::make_unique<GroupedAggregateHashTable>(context, allocator, radix_ht.group_types, radix_ht.group_validity);
	for (idx_t begin = 0; begin < keys.size(); begin += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, keys.size() - begin);
		decoded.Reset();
		for (idx_t i = 0; i < count; i++) {
			CreateSortKeyHelpers::DecodeSortKey(keys[begin + i], decoded, i, bound.Order());
		}
		decoded.SetChildCardinality(count);
		for (idx_t i = 0; i < bound.Columns().size(); i++) {
			groups.data[bound.Columns()[i]].Reference(decoded.data[i]);
		}
		gstate.admitted->FindOrCreateGroups(groups, addresses);
	}
	if (gstate.admitted->Count() >= bound.Limit()) {
		gstate.full_admitted.store(gstate.admitted.get(), std::memory_order_release);
	}
	gstate.frozen.store(true, std::memory_order_release);
}

static idx_t UniqueCountBound(const GroupedAggregateHashTable &ht) {
	return MinValue(ht.GetHLLUpperBound(), ht.GetMaterializedCount());
}

static bool MostlyUnique(const idx_t unique_count, const idx_t sink_count) {
	//! If the number of unique values is greater than this percentage, we skip lookups altogether
	static constexpr double SKIP_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD = 0.95;
	return static_cast<double>(unique_count) / static_cast<double>(sink_count) >
	       SKIP_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD;
}

void DecideAdaptation(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate) {
	//! If the deduplication rate could be increased by this number, we increase our sink capacity
	static constexpr double CAPACITY_INCREASE_DEDUPLICATION_RATE_THRESHOLD = 2.0;

	if (gstate.external) {
		return; // Shouldn't adapt after this flag has been set
	}

	auto &ht = *lstate.ht;
	const auto sink_count = ht.GetSinkCount();
	D_ASSERT(sink_count >= RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD);

	// Deduplicated count (affected by HT size)
	const auto deduplicated_count = ht.GetMaterializedCount();
	// Estimated unique count (unaffected by HT size)
	const auto hll_count = UniqueCountBound(ht);

	// Compute actual deduplicated percentage and potential deduplicated count (estimated by hll)
	const auto deduplicated_percentage = static_cast<double>(deduplicated_count) / static_cast<double>(sink_count);
	const auto hll_percentage = static_cast<double>(hll_count) / static_cast<double>(sink_count);
	if (MostlyUnique(hll_count, sink_count)) {
		// Almost everything is unique, skip lookups, just append, defer deduplication to GetData phase
		ht.SkipLookups();
		return;
	}

	const auto potential_increase_rate = deduplicated_percentage / hll_percentage;
	if (potential_increase_rate > CAPACITY_INCREASE_DEDUPLICATION_RATE_THRESHOLD) {
		// We could be deduplicating a lot better, increase HT capacity
		D_ASSERT(IsPowerOfTwo(RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD));
		const auto new_capacity = MinValue(GroupedAggregateHashTable::GetCapacityForCount(hll_count),
		                                   RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD);
		lstate.local_sink_capacity = MaxValue(gstate.config.sink_capacity, new_capacity);
		gstate.any_abandoned = true;
		ht.Abandon();
		ht.Resize(lstate.local_sink_capacity);
	}
}

// Grow abandoned_data (frozen at the radix bits of when we first went external) up to the current radix bits, so it
// never has fewer partitions than the data merged into it - Repartition/Combine only handle new >= old.
void GrowAbandonedDataToRadixBits(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                                  const idx_t radix_bits) {
	if (!lstate.abandoned_data ||
	    lstate.abandoned_data->PartitionCount() >= RadixPartitioning::NumberOfPartitions(radix_bits)) {
		return;
	}
	auto new_abandoned_data = std::make_unique<PartitionedTupleData>(
	    BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE, radix_bits,
	    gstate.radix_ht.GetLayout().ColumnCount() - 1, context);
	absl::Cleanup destroy = [&] {
		GroupedAggregateHashTable::DestroyStates(*new_abandoned_data);
	};
	lstate.abandoned_data->Repartition(context, *new_abandoned_data);
	std::move(destroy).Cancel();
	lstate.abandoned_data = std::move(new_abandoned_data);
}

static void AbandonHTData(ClientContext &context, GroupedAggregateHashTable &ht, PartitionedTupleData &abandoned_data) {
	auto data = ht.AcquirePartitionedData();
	absl::Cleanup destroy = [&] {
		GroupedAggregateHashTable::DestroyStates(*data);
	};
	data->Repartition(context, abandoned_data);
	std::move(destroy).Cancel();
}

// Grow a set of exported collections to a larger partition count by splitting each collection
// sequentially, so that only one source and its split targets are ever appended to at a time
void GrowExportedData(ClientContext &context, RadixHTGlobalSinkState &gstate,
                      std::vector<std::unique_ptr<ColumnDataCollection>> &exported, idx_t new_partition_count) {
	const auto old_partition_count = exported.size();
	D_ASSERT(new_partition_count > old_partition_count);
	D_ASSERT(new_partition_count % old_partition_count == 0);
	const auto fan_out = new_partition_count / old_partition_count;
	const auto radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(new_partition_count);
	const auto hash_col_idx = gstate.radix_ht.GetLayout().ColumnCount() - 1;

	std::vector<std::unique_ptr<ColumnDataCollection>> grown(new_partition_count);
	DataChunk chunk;
	DataChunk target_chunk;
	for (idx_t old_idx = 0; old_idx < old_partition_count; old_idx++) {
		if (!exported[old_idx] || exported[old_idx]->Count() == 0) {
			continue;
		}
		auto &source = *exported[old_idx];
		if (chunk.data.empty()) {
			chunk.Initialize(Allocator::Get(context), source.Types());
			target_chunk.Initialize(Allocator::Get(context), source.Types());
		}
		ColumnDataScanState scan_state;
		source.InitializeScan(scan_state, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
		SelectionVector sel(STANDARD_VECTOR_SIZE);
		while (source.Scan(scan_state, chunk)) {
			const auto count = chunk.size();
			const auto hashes = FlatVector::GetData<hash_t>(chunk.data[hash_col_idx]);
			for (idx_t target = 0; target < fan_out; target++) {
				const idx_t target_idx = old_idx * fan_out + target;
				idx_t sel_count = 0;
				for (idx_t i = 0; i < count; i++) {
					if (RadixPartitioning::ApplyMask(hashes[i], radix_bits) == target_idx) {
						sel.set_index(sel_count++, i);
					}
				}
				if (sel_count == 0) {
					continue;
				}
				if (!grown[target_idx]) {
					grown[target_idx] =
					    std::make_unique<ColumnDataCollection>(BufferManager::GetBufferManager(context), source.Types());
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

// Export the abandoned states to spillable storage, so that their arena can be freed.
// Every abandoned partition is exported sequentially into its own column collection, so
// only one collection is being appended to at any time.
void ExportAbandonedData(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate) {
	if (!lstate.abandoned_data || lstate.abandoned_data->Count() == 0) {
		return;
	}
	const auto partition_count = lstate.abandoned_data->PartitionCount();
	const auto radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(partition_count);
	const auto hash_col_idx = gstate.radix_ht.GetLayout().ColumnCount() - 1;
	if (!lstate.abandoned_exported_data.empty() && lstate.abandoned_exported_data.size() < partition_count) {
		// The abandoned data has grown to more radix bits since we last exported, grow to match
		GrowExportedData(context, gstate, lstate.abandoned_exported_data, partition_count);
	}
	if (lstate.abandoned_exported_data.size() < partition_count) {
		lstate.abandoned_exported_data.resize(partition_count);
	}
	auto exported_radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(lstate.abandoned_exported_data.size());
	ArenaAllocator scratch_allocator(Allocator::Get(context));
	auto &partitions = lstate.abandoned_data->GetPartitions();
	for (idx_t partition_idx = 0; partition_idx < partition_count; partition_idx++) {
		auto &partition = *partitions[partition_idx];
		if (partition.Count() == 0) {
			continue;
		}
		AggregateStateSpilling::ExportStates(context, gstate.radix_ht.GetLayout(), *gstate.spill_plan, partition,
		                                     lstate.abandoned_exported_data, exported_radix_bits, scratch_allocator);
	}
	// The finalize phase imports and combines one exported partition at a time, so their size
	// must stay well below the memory limit: grow the exported partitions when they get too big
	idx_t exported_bytes = 0;
	for (auto &exported : lstate.abandoned_exported_data) {
		exported_bytes += exported ? exported->SizeInBytes() : 0;
	}
	while (exported_bytes / lstate.abandoned_exported_data.size() >
	           gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR &&
	       exported_radix_bits + RadixHTConfig::REPARTITION_RADIX_BITS <=
	           RadixHTConfig::MAXIMUM_FINAL_SINK_RADIX_BITS) {
		{
			// Widening beyond the native width forces every subsequent combine to export its
			// rows. Once rows were combined natively, the exported width must stay instead.
			const absl::MutexLock guard {gstate.lock};
			if (gstate.spill_phase == SpillPhase::NATIVE_COMBINE_STARTED) {
				break;
			}
			gstate.spill_phase = SpillPhase::EXPORTED_ONLY;
		}
		exported_radix_bits += RadixHTConfig::REPARTITION_RADIX_BITS;
		GrowExportedData(context, gstate, lstate.abandoned_exported_data,
		                 RadixPartitioning::NumberOfPartitions(exported_radix_bits));
	}
	// The source rows were destroyed as they were exported, start over with an empty collection
	lstate.abandoned_data =
	    std::make_unique<PartitionedTupleData>(BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(),
	                                    MemoryTag::HASH_TABLE, radix_bits, hash_col_idx, context);
}

// Whether the aggregate arena alone approaches the thread memory limit
bool StatePressureExceeded(RadixHTGlobalSinkState &gstate, GroupedAggregateHashTable &ht) {
	return ht.GetAggregateAllocator()->AllocationSize() >
	       gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR;
}

// Whether this thread's aggregate states should be exported to spillable storage
bool ShouldExportStates(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate, GroupedAggregateHashTable &ht) {
	const auto arena_size = ht.GetAggregateAllocator()->AllocationSize();
	if (arena_size == 0) {
		// every current state is inline, and exporting would only cost
		return false;
	}
	if (StatePressureExceeded(gstate, ht) || !lstate.abandoned_exported_data.empty()) {
		return true;
	}
	if (!gstate.external) {
		return false;
	}
	return arena_size >= gstate.GetThreadLimit() / RadixHTConfig::AGGREGATE_STATE_SPILL_DIVISOR;
}

void GrowReservation(ClientContext &context, RadixHTGlobalSinkState &gstate, const idx_t aggregate_allocator_size,
                     const idx_t thread_size) ABSL_EXCLUSIVE_LOCKS_REQUIRED(gstate.lock) {
	auto &temporary_memory_state = *gstate.temporary_memory_state;
	temporary_memory_state.SetMinimumReservation(aggregate_allocator_size * gstate.number_of_threads +
	                                             gstate.minimum_reservation);
	auto remaining_size =
	    MaxValue<idx_t>(gstate.number_of_threads * thread_size, temporary_memory_state.GetRemainingSize());
	temporary_memory_state.SetRemainingSizeAndUpdateReservation(context, 2 * remaining_size);
}

static void FoldGenerations(ClientContext &context, RadixHTLocalSinkState &lstate, PartitionedTupleData &target) {
	for (auto &generation : lstate.generations) {
		generation->Repartition(context, target);
	}
	lstate.generations.clear();
	lstate.generation_count = 0;
}

void MaybeRepartition(ClientContext &context, RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                      const bool combine) {
	auto &config = gstate.config;
	auto &ht = *lstate.ht;

	// Check if we're approaching the memory limit
	idx_t generation_size = 0;
	for (auto &generation : lstate.generations) {
		generation_size += generation->SizeInBytes();
	}
	const auto aggregate_allocator_size = ht.GetAggregateAllocator()->AllocationSize();
	const auto total_size = aggregate_allocator_size + ht.GetPartitionedData().SizeInBytes() + generation_size +
	                        ht.Capacity() * sizeof(ht_entry_t);
	if (total_size > gstate.GetThreadLimit()) {
		// We're over the thread memory limit
		if (!gstate.external) {
			// We haven't yet triggered out-of-core behavior, but maybe we don't have to, grab the lock and check again
			const absl::MutexLock guard {gstate.lock};
			if (total_size > gstate.GetThreadLimit()) {
				// Out-of-core would be triggered below, update minimum reservation and try to increase the reservation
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
				    BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE,
				    external_radix_bits, gstate.radix_ht.GetLayout().ColumnCount() - 1, context);
			} else {
				GrowAbandonedDataToRadixBits(context, gstate, lstate, external_radix_bits);
			}
			ht.SetRadixBits(external_radix_bits);
			AbandonHTData(context, ht, *lstate.abandoned_data);
			FoldGenerations(context, lstate, *lstate.abandoned_data);
		}
	}

	// We can go external when there are few threads, but we shouldn't repartition here
	if (!combine && gstate.number_of_threads <= RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
		return;
	}

	const auto partition_count = ht.GetPartitionedData().PartitionCount();
	const auto current_radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(partition_count);
	D_ASSERT(current_radix_bits <= config.GetRadixBits());

	const auto row_size_per_partition = (ht.GetMaterializedCount() + lstate.generation_count) *
	                                    ht.GetPartitionedData().GetLayout().GetRowWidth() / partition_count;
	if (row_size_per_partition >
	    LossyNumericCast<idx_t>(config.BLOCK_FILL_FACTOR * static_cast<double>(gstate.block_alloc_size))) {
		// We crossed our block filling threshold, try to increment radix bits
		const auto bytes_per_row = (ht.GetPartitionedData().SizeInBytes() + generation_size) /
		                           (ht.GetMaterializedCount() + lstate.generation_count);
		config.SetRadixBits(config.SinkRadixBitsTarget(bytes_per_row));
	}

	const auto global_radix_bits = config.GetRadixBits();
	if (current_radix_bits == global_radix_bits) {
		return; // We're already on the right number of radix bits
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

void RadixPartitionedHashTable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                                     DataChunk &payload_input, const std::vector<idx_t> &filter) const {
	auto &gstate = input.global_state.Cast<RadixHTGlobalSinkState>();
	auto &lstate = input.local_state.Cast<RadixHTLocalSinkState>();
	if (!lstate.ht) {
		lstate.local_sink_capacity = gstate.config.sink_capacity;
		lstate.ht = CreateHT(context.client, lstate.local_sink_capacity, gstate.config.GetRadixBits());
		if (gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
			// Not using grow strategy, so we enable the HLL to potentially adapt later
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

	auto &group_chunk = lstate.group_chunk;
	PopulateGroupChunk(group_chunk, chunk);

	auto &ht = *lstate.ht;
	if (op.group_limit.limit.IsValid() && (gstate.group_bound || op.group_limit.columns.empty())) {
		idx_t admitted;
		optional_ptr<GroupLimitBoundSink> bound;
		if (gstate.group_bound && !gstate.frozen.load(std::memory_order_acquire)) {
			if (!lstate.bound) {
				lstate.bound =
				    std::make_unique<GroupLimitBoundSink>(BufferAllocator::Get(context.client), *gstate.group_bound);
			}
			bound = lstate.bound.get();
			admitted = bound->Admit(*gstate.group_bound, group_chunk, lstate.admitted_sel);
		} else {
			admitted = AdmitGroups(context.client, *this, gstate, lstate, group_chunk);
		}
		if (admitted == 0) {
			return;
		}
		const auto new_groups =
		    lstate.admitted_groups.Add(ht, group_chunk, payload_input, filter, lstate.admitted_sel, admitted);
		if (bound && new_groups != 0) {
			bound->AddNewGroups(*gstate.group_bound, ht, new_groups, group_chunk.GetTypes(), gstate.any_abandoned);
		}
	} else {
		ht.AddChunk(group_chunk, payload_input, filter);
	}

	// Decide whether we should adapt our strategy to the data
	if (!lstate.adapted && lstate.ht->GetSinkCount() >= RadixHTLocalSinkState::ADAPTIVITY_THRESHOLD) {
		DecideAdaptation(gstate, lstate);
		ht.EnableHLL(false); // Can be disabled now (costs 5-10% performance in worst case, single column distinct)
		lstate.adapted = true;
	}

	if (gstate.spill_plan && !gstate.external && StatePressureExceeded(gstate, ht)) {
		const absl::MutexLock guard {gstate.lock};
		if (StatePressureExceeded(gstate, ht)) {
			const auto aggregate_allocator_size = ht.GetAggregateAllocator()->AllocationSize();
			GrowReservation(context.client, gstate, aggregate_allocator_size,
			                RadixHTConfig::AGGREGATE_STATE_PRESSURE_DIVISOR * aggregate_allocator_size);
		}
	}

	if (ht.Count() + STANDARD_VECTOR_SIZE < GroupedAggregateHashTable::ResizeThreshold(lstate.local_sink_capacity) &&
	    !(gstate.spill_plan && StatePressureExceeded(gstate, ht))) {
		// We can fit another chunk, and the aggregate states are not under memory pressure either.
		// The state check matters for few groups with large states: those never fill the hash
		// table, but their arena must still be flushed and exported before it exhausts the limit.
		return;
	}

	if (gstate.group_bound && !gstate.group_bound->Ordered() && gstate.group_bound->Limit() < ht.Count() &&
	    !gstate.frozen.load(std::memory_order_relaxed)) {
		FreezeGroupBound(context.client, *this, gstate);
	}

	if (gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD || gstate.external) {
		if (!lstate.adapted && !gstate.external && MostlyUnique(UniqueCountBound(ht), ht.GetSinkCount())) {
			ht.SkipLookups();
			ht.EnableHLL(false);
			lstate.adapted = true;
		}
		// 'Reset' the HT without taking its data, we can just keep appending to the same collection
		// This only works because we never resize the HT
		// We don't do this when running with 1 or 2 threads, it only makes sense when there's many threads
		gstate.any_abandoned = true;
		ht.Abandon();
	}

	// Check if we need to repartition
	const auto radix_bits_before = ht.GetRadixBits();
	MaybeRepartition(context.client, gstate, lstate, false);
	const auto repartitioned = radix_bits_before != ht.GetRadixBits();

	if (repartitioned && ht.Count() != 0) {
		// We repartitioned, but we didn't clear the pointer table / reset the count because we're on 1 or 2 threads
		gstate.any_abandoned = true;
		ht.Abandon();
		if (gstate.external) {
			ht.Resize(lstate.local_sink_capacity);
		}
	}

	if (gstate.spill_plan && ShouldExportStates(gstate, lstate, ht)) {
		// Move everything the HT has abandoned out of it, export the states, and free the arena,
		// so that the state payloads can spill with the rest of the data
		if (!gstate.external) {
			// State pressure also makes the sink external: the finalize phase processes one
			// partition at a time, so the partitions must shrink to fit their states in memory
			gstate.config.SetRadixBitsToExternal();
			ht.SetRadixBits(gstate.config.GetRadixBits());
		}
		gstate.any_abandoned = true;
		ht.Abandon();
		if (!lstate.abandoned_data) {
			lstate.abandoned_data = std::make_unique<PartitionedTupleData>(
			    BufferManager::GetBufferManager(context.client), gstate.radix_ht.GetLayoutPtr(), MemoryTag::HASH_TABLE,
			    ht.GetRadixBits(), gstate.radix_ht.GetLayout().ColumnCount() - 1, context.client);
		} else {
			GrowAbandonedDataToRadixBits(context.client, gstate, lstate, ht.GetRadixBits());
		}
		AbandonHTData(context.client, ht, *lstate.abandoned_data);
		ExportAbandonedData(context.client, gstate, lstate);
		ht.GetAggregateAllocator()->FreeAll();
	}

	// TODO: combine early and often
}

void RadixPartitionedHashTable::Combine(ExecutionContext &context, GlobalSinkState &gstate_p,
                                        LocalSinkState &lstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	auto &lstate = lstate_p.Cast<RadixHTLocalSinkState>();
	if (!lstate.ht) {
		return;
	}
	if (gstate.rank && gstate.pruning) {
		RaiseFloorFromTable(*gstate.pruning, *lstate.ht);
	}

	// Set any_combined, then check one last time whether we need to repartition
	gstate.any_combined = true;
	MaybeRepartition(context.client, gstate, lstate, true);

	auto &ht = *lstate.ht;
	auto lstate_data = ht.AcquirePartitionedData(gstate.TakeSpareData(ht.GetRadixBits()));
	absl::Cleanup destroy = [&] {
		if (lstate_data) {
			GroupedAggregateHashTable::DestroyStates(*lstate_data);
		}
	};
	if (lstate.abandoned_data) {
		// Data is abandoned when the sink goes external, and also when aggregate state pressure
		// forces the states to be exported without the sink being external
		D_ASSERT(gstate.external || gstate.spill_plan);
		// The global radix bits may have grown after we last sized abandoned_data - grow it to match before
		// combining
		GrowAbandonedDataToRadixBits(context.client, gstate, lstate, gstate.config.GetRadixBits());
		D_ASSERT(lstate.abandoned_data->PartitionCount() == lstate.ht->GetPartitionedData().PartitionCount());
		D_ASSERT(lstate.abandoned_data->PartitionCount() ==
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
		// The decision between combining rows natively and exporting them must be synchronized
		// with the exported width: after it grew beyond the native width, every combine must
		// export, and conversely a native combine pins the exported width for good
		const absl::MutexLock guard {gstate.lock};
		if (gstate.spill_phase == SpillPhase::EXPORTED_ONLY) {
			must_export = true;
		} else {
			gstate.spill_phase = SpillPhase::NATIVE_COMBINE_STARTED;
		}
	}
	if (gstate.spill_plan && (must_export || ShouldExportStates(gstate, lstate, ht))) {
		// Everything this thread produced is in abandoned_data now, export it and free the arena
		ExportAbandonedData(context.client, gstate, lstate);
		ht.GetAggregateAllocator()->FreeAll();
	}

	auto aggregate_allocator = ht.GetAggregateAllocator();

	const absl::MutexLock guard {gstate.lock};
	D_ASSERT(!gstate.finalized);
	if (gstate.pruning) {
		gstate.sink_rows += ht.GetSinkCount();
	}
	gstate.local_data.push_back(std::move(lstate.abandoned_data));
	if (!lstate.abandoned_exported_data.empty()) {
		if (gstate.uncombined_exported_data.empty()) {
			gstate.uncombined_exported_data = std::move(lstate.abandoned_exported_data);
		} else {
			if (gstate.uncombined_exported_data.size() < lstate.abandoned_exported_data.size()) {
				GrowExportedData(context.client, gstate, gstate.uncombined_exported_data,
				                 lstate.abandoned_exported_data.size());
			} else if (lstate.abandoned_exported_data.size() < gstate.uncombined_exported_data.size()) {
				GrowExportedData(context.client, gstate, lstate.abandoned_exported_data,
				                 gstate.uncombined_exported_data.size());
			}
			for (idx_t i = 0; i < gstate.uncombined_exported_data.size(); i++) {
				if (!lstate.abandoned_exported_data[i]) {
					continue;
				}
				if (gstate.uncombined_exported_data[i]) {
					gstate.uncombined_exported_data[i]->Combine(*lstate.abandoned_exported_data[i]);
				} else {
					gstate.uncombined_exported_data[i] = std::move(lstate.abandoned_exported_data[i]);
				}
			}
			lstate.abandoned_exported_data.clear();
		}
	}
	if (aggregate_allocator->AllocationSize() != 0) {
		gstate.stored_allocators.emplace_back(std::move(aggregate_allocator));
		gstate.stored_allocators_size += gstate.stored_allocators.back()->AllocationSize();
	}
}

void RadixPartitionedHashTable::Finalize(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSinkState>();
	const absl::MutexLock guard {gstate.lock};
	D_ASSERT(!gstate.finalized);

	for (auto &data : gstate.local_data) {
		if (!gstate.uncombined_data) {
			gstate.uncombined_data = std::move(data);
			continue;
		}
		gstate.uncombined_data->Combine(*data);
		gstate.spare_data.push_back(std::move(data));
	}
	gstate.local_data.clear();

	if (!gstate.uncombined_exported_data.empty() &&
	    (!gstate.uncombined_data ||
	     gstate.uncombined_exported_data.size() != gstate.uncombined_data->PartitionCount())) {
		// The exported side grew to more partitions than the native side, which only happens when
		// state pressure made every thread drain: all rows travel in the exported form
		D_ASSERT(gstate.spill_phase == SpillPhase::EXPORTED_ONLY);
		D_ASSERT(!gstate.uncombined_data || gstate.uncombined_data->Count() == 0);
		gstate.count_before_combining = 0;
		const auto n_partitions = gstate.uncombined_exported_data.size();
		gstate.partitions.reserve(n_partitions);
		for (idx_t i = 0; i < n_partitions; i++) {
			auto empty_data =
			    std::make_unique<TupleDataCollection>(BufferManager::GetBufferManager(context), gstate.radix_ht.GetLayoutPtr(),
			                                   MemoryTag::HASH_TABLE, nullptr, context);
			gstate.partitions.emplace_back(std::make_unique<AggregatePartition>(std::move(empty_data)));
			auto &partition = *gstate.partitions.back();
			partition.exported_data = std::move(gstate.uncombined_exported_data[i]);
			if (partition.exported_data) {
				gstate.count_before_combining += partition.exported_data->Count();
				gstate.max_partition_size =
				    MaxValue(gstate.max_partition_size,
				             RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER * partition.exported_data->SizeInBytes());
			}
		}
		gstate.uncombined_exported_data.clear();
	} else if (gstate.uncombined_data) {
		auto &uncombined_data = *gstate.uncombined_data;
		gstate.count_before_combining = uncombined_data.Count();

		// If true there is no need to combine, it was all done by a single thread in a single HT.
		// This is the case when only one thread contributed data and the HT never overflowed its
		// capacity (which would have caused Abandon() to be called, creating duplicates).
		const auto single_ht = !gstate.external && gstate.active_threads == 1 && !gstate.any_abandoned;

		auto &uncombined_partition_data = uncombined_data.GetPartitions();
		const auto n_partitions = uncombined_partition_data.size();
		gstate.partitions.reserve(n_partitions);
		for (idx_t i = 0; i < n_partitions; i++) {
			auto &partition = uncombined_partition_data[i];
			auto partition_size =
			    partition->SizeInBytes() +
			    GroupedAggregateHashTable::GetCapacityForCount(partition->Count()) * sizeof(ht_entry_t);

			gstate.partitions.emplace_back(std::make_unique<AggregatePartition>(std::move(partition)));
			if (!gstate.uncombined_exported_data.empty()) {
				D_ASSERT(gstate.uncombined_exported_data.size() == n_partitions);
				gstate.partitions.back()->exported_data = std::move(gstate.uncombined_exported_data[i]);
				if (gstate.partitions.back()->exported_data) {
					gstate.count_before_combining += gstate.partitions.back()->exported_data->Count();
					partition_size += RadixHTConfig::EXPORTED_STATE_MEMORY_MULTIPLIER *
					                  gstate.partitions.back()->exported_data->SizeInBytes();
				}
			}
			gstate.max_partition_size = MaxValue(gstate.max_partition_size, partition_size);
			if (single_ht) {
				gstate.finalize_done++;
				gstate.partitions.back()->finalized = true;
				gstate.partitions.back()->state = AggregatePartitionState::READY_TO_SCAN;
			}
		}
	} else {
		gstate.count_before_combining = 0;
	}

	// Minimum of combining one partition at a time
	gstate.temporary_memory_state->SetMinimumReservation(gstate.stored_allocators_size + gstate.max_partition_size);
	// Set size to 0 until the scan actually starts
	gstate.temporary_memory_state->SetZero();
	gstate.finalized = true;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
idx_t RadixPartitionedHashTable::MaxThreads(GlobalSinkState &sink_p) const {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	if (sink.partitions.empty()) {
		return 0;
	}

	idx_t filled = 0;
	for (auto &partition : sink.partitions) {
		if ((partition->data && partition->data->Count() != 0) ||
		    (partition->exported_data && partition->exported_data->Count() != 0)) {
			filled++;
		}
	}
	const auto max_threads =
	    filled <= 1 ? idx_t(1) : MinValue<idx_t>(TaskScheduler::QueryThreads(sink.context), sink.partitions.size());
	sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
	    sink.context, sink.stored_allocators_size + max_threads * sink.max_partition_size);

	// we cannot spill aggregate state memory
	const auto usable_memory = sink.temporary_memory_state->GetReservation() > sink.stored_allocators_size
	                               ? sink.temporary_memory_state->GetReservation() - sink.stored_allocators_size
	                               : 0;
	// This many partitions will fit given our reservation (at least 1))
	const auto partitions_fit = MaxValue<idx_t>(usable_memory / sink.max_partition_size, 1);

	// Minimum of the two
	return MinValue<idx_t>(partitions_fit, max_threads);
}

void RadixPartitionedHashTable::SetMultiScan(GlobalSinkState &sink_p) {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	sink.scan_pin_properties = TupleDataPinProperties::UNPIN_AFTER_DONE;
}

enum class RadixHTSourceTaskType : uint8_t { NO_TASK, FINALIZE, SCAN };

class RadixHTLocalSourceState;

class RadixHTGlobalSourceState : public GlobalSourceState {
public:
	RadixHTGlobalSourceState(ClientContext &context, const RadixPartitionedHashTable &radix_ht);

	//! Assigns a task to a local source state
	SourceResultType AssignTask(RadixHTGlobalSinkState &sink, RadixHTLocalSourceState &lstate,
	                            InterruptState &interrupt_state);

public:
	//! The client context
	ClientContext &context;
	//! For synchronizing the source phase
	std::atomic<bool> finished;

	//! Column ids for scanning
	std::vector<column_t> column_ids;

	//! For synchronizing tasks
	std::atomic<idx_t> task_idx;
	std::atomic<idx_t> task_done;
	//! Scan progress: the partitions whose scan started, the rows in these partitions, and the rows scanned
	std::atomic<idx_t> started_partitions;
	std::atomic<idx_t> started_rows;
	std::atomic<idx_t> scanned_rows;
	//! The scan progress estimate drops when a larger partition starts scanning
	MonotonicProgress scan_progress;
};

enum class RadixHTScanStatus : uint8_t { INIT, IN_PROGRESS, DONE };

struct GroupBoundSourceState {
	GroupBoundSourceState(Allocator &allocator, const std::vector<LogicalType> &group_types, const GroupLimitBound &bound)
	    : filter(allocator, bound) {
		groups.InitializeEmpty(group_types);
	}

	GroupLimitBoundFilter filter;
	DataChunk groups;
	optional_ptr<const GroupedAggregateHashTable> admitted;
	AggregateHTLookupState lookup_state;
};

class RankedRows {
public:
	virtual ~RankedRows() = default;
	virtual void Add(GroupRank &rank, DataChunk &values, const data_ptr_t *rows) = 0;
	virtual void Finish(GroupRank &rank, std::vector<data_ptr_t> &rows) = 0;
};

template <typename CODEC>
class BufferedRankedRows final : public RankedRows {
public:
	BufferedRankedRows(Allocator &allocator, const GroupRank &rank)
	    : buffer(allocator, rank.key_width, rank.limit), filter(allocator, rank.types, rank.order),
	      sel(STANDARD_VECTOR_SIZE) {
		admitted.InitializeEmpty(rank.types);
	}

	void Add(GroupRank &rank, DataChunk &values, const data_ptr_t *rows) final {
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

	void Finish(GroupRank &rank, std::vector<data_ptr_t> &rows) final {
		buffer.Finish(rank.boundary);
		rows.clear();
		for (auto &key : buffer.Keys()) {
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

static std::unique_ptr<RankedRows> CreateRankedRows(Allocator &allocator, const GroupRank &rank) {
	return CreateForSortKeyWidth<BufferedRankedRows, RankedRows, SortKeyType::PAYLOAD_FIXED_16,
	                             SortKeyType::PAYLOAD_FIXED_24, SortKeyType::PAYLOAD_FIXED_32>(rank.key_width,
	                                                                                           allocator, rank);
}

struct GroupRankSource {
	GroupRankSource(Allocator &allocator, const GroupRank &rank, const TupleDataLayout &layout) {
		chunk.Initialize(allocator, rank.types);
		if (!rank.group_columns.empty()) {
			TupleDataCollection::InitializeChunkState(gather_state, layout.GetTypes(), rank.group_columns);
		}
	}

	DataChunk chunk;
	TupleDataChunkState gather_state;
	std::vector<data_ptr_t> rows;
	idx_t emitted = 0;
};

class RadixHTLocalSourceState : public LocalSourceState {
public:
	explicit RadixHTLocalSourceState(ExecutionContext &context, const RadixPartitionedHashTable &radix_ht);
	void ResetForReuse();

public:
	//! Do the work this thread has been assigned
	void ExecuteTask(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, DataChunk &chunk);
	//! Whether this thread has finished the work it has been assigned
	bool TaskFinished();

private:
	//! Execute the finalize or scan task
	void Finalize(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate);
	void CombinePruned(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, AggregatePartition &partition,
	                   idx_t radix_bits, idx_t max_slice_bits);
	void Scan(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, DataChunk &chunk);
	void SelectRanked(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, AggregatePartition &partition);
	void RankRows(GroupRank &rank, RankedRows &ranked, TupleDataCollection &data, Vector &rows, idx_t count);
	void PublishFloor(CountPruning &pruning);
	void ScanRanked(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, AggregatePartition &partition,
	                DataChunk &chunk);
	void EndScan(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, AggregatePartition &partition);

public:
	//! Current status of a Scan
	RadixHTScanStatus scan_status;
	//! Current task and index
	RadixHTSourceTaskType task;
	idx_t task_idx;

	//! Thread-local HT that is re-used to Finalize
	std::unique_ptr<GroupedAggregateHashTable> ht;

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
	SelectionVector alive_sel;
	Vector alive_row_locations;
	std::vector<std::unique_ptr<Vector>> alive_cast_vectors;
	SelectionVector bound_sel {STANDARD_VECTOR_SIZE};
	std::unique_ptr<GroupBoundSourceState> bound;
	std::unique_ptr<TopCandidates> candidates;
	idx_t candidates_partition = DConstants::INVALID_INDEX;
	std::unique_ptr<CountBins> bins;
	std::vector<int64_t> top_counts;
	std::unique_ptr<GroupRankSource> rank_source;
	bool ranked = false;
};

std::unique_ptr<GlobalSourceState> RadixPartitionedHashTable::GetGlobalSourceState(ClientContext &context) const {
	return std::make_unique<RadixHTGlobalSourceState>(context, *this);
}

std::unique_ptr<LocalSourceState> RadixPartitionedHashTable::GetLocalSourceState(ExecutionContext &context) const {
	return std::make_unique<RadixHTLocalSourceState>(context, *this);
}

void RadixPartitionedHashTable::ResetGlobalSourceState(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<RadixHTGlobalSourceState>();
	gstate.finished = false;
	gstate.task_idx = 0;
	gstate.task_done = 0;
	gstate.started_partitions = 0;
	gstate.started_rows = 0;
	gstate.scanned_rows = 0;
	gstate.scan_progress.Reset();
}

RadixHTGlobalSourceState::RadixHTGlobalSourceState(ClientContext &context_p, const RadixPartitionedHashTable &radix_ht)
    : context(context_p), finished(false), task_idx(0), task_done(0), started_partitions(0), started_rows(0),
      scanned_rows(0) {
	for (column_t column_id = 0; column_id < radix_ht.group_types.size(); column_id++) {
		column_ids.push_back(column_id);
	}
}

SourceResultType RadixHTGlobalSourceState::AssignTask(RadixHTGlobalSinkState &sink, RadixHTLocalSourceState &lstate,
                                                      InterruptState &interrupt_state) {
	// First, try to get a partition index
	lstate.task_idx = task_idx++;
	if (finished || lstate.task_idx >= sink.partitions.size()) {
		lstate.ht.reset();
		return SourceResultType::FINISHED;
	}

	// We got a partition index
	auto &partition = *sink.partitions[lstate.task_idx];
	const absl::MutexLock partition_guard {partition.lock};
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
		throw InternalException("Unexpected AggregatePartitionState in RadixHTLocalSourceState::Finalize!");
	}
}

RadixHTLocalSourceState::RadixHTLocalSourceState(ExecutionContext &context, const RadixPartitionedHashTable &radix_ht)
    : layout(radix_ht.GetLayout().Copy()), aggregate_allocator(BufferAllocator::Get(context.client)),
      row_state(aggregate_allocator), alive_sel(STANDARD_VECTOR_SIZE), alive_row_locations(LogicalType::POINTER) {
	auto &allocator = BufferAllocator::Get(context.client);
	auto scan_chunk_types = radix_ht.group_types;
	for (auto &aggr_type : radix_ht.op.aggregate_return_types) {
		scan_chunk_types.push_back(aggr_type);
	}
	scan_chunk.Initialize(allocator, scan_chunk_types);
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
	bound.reset();
	candidates.reset();
	candidates_partition = DConstants::INVALID_INDEX;
	bins.reset();
	top_counts.clear();
	rank_source.reset();
	ranked = false;
}

void RadixPartitionedHashTable::ResetLocalSourceState(ExecutionContext &context, LocalSourceState &lstate_p) const {
	auto &lstate = lstate_p.Cast<RadixHTLocalSourceState>();
	lstate.ResetForReuse();
}

void RadixHTLocalSourceState::ExecuteTask(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate,
                                          DataChunk &chunk) {
	D_ASSERT(task != RadixHTSourceTaskType::NO_TASK);
	switch (task) {
	case RadixHTSourceTaskType::FINALIZE:
		Finalize(sink, gstate);
		break;
	case RadixHTSourceTaskType::SCAN:
		Scan(sink, gstate, chunk);
		break;
	default:
		throw InternalException("Unexpected RadixHTSourceTaskType in ExecuteTask!");
	}
}

static idx_t FinalizeCapacityLimit(ClientContext &context, const TupleDataCollection &data) {
	const auto n_threads = TaskScheduler::QueryThreads(context);
	const auto memory_limit = BufferManager::GetBufferManager(context).GetMaxMemory();
	const idx_t thread_limit = LossyNumericCast<idx_t>(0.6 * double(memory_limit) / double(n_threads));
	const idx_t size_per_entry = data.SizeInBytes() / MaxValue<idx_t>(data.Count(), 1) +
	                             idx_t(GroupedAggregateHashTable::LOAD_FACTOR * sizeof(ht_entry_t));
	return MaxValue(NextPowerOfTwo(thread_limit / size_per_entry), GroupedAggregateHashTable::InitialCapacity());
}

void RadixHTLocalSourceState::CombinePruned(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate,
                                            AggregatePartition &partition, const idx_t radix_bits,
                                            const idx_t max_slice_bits) {
	if (!bins) {
		const auto &layout = sink.radix_ht.GetLayout();
		bins = std::make_unique<CountBins>(*sink.pruning, layout.GetOffsets()[layout.ColumnCount() - 1]);
	}
	const auto mean_count = double(sink.sink_rows) / double(MaxValue<idx_t>(sink.count_before_combining, 1));
	auto combined_rows = partition.data->Count();
	const auto filtered = bins->Prunes(combined_rows, mean_count);
	if (filtered) {
		bins->ResetPositional(combined_rows);
		GroupedAggregateHashTable::InPlaceCombine::AddRows(*bins, *partition.data);
		combined_rows = bins->KeptRows(combined_rows);
	}
	const auto sliceable = sink.radix_ht.GetLayout().AllConstant();
	const auto slice_bits_for = [&](const idx_t rows) {
		idx_t bits = 0;
		while (sliceable && (rows >> bits) > sink.config.sink_capacity && bits < max_slice_bits) {
			bits++;
		}
		return bits;
	};
	const auto slice_bits = slice_bits_for(combined_rows);
	const auto ranks_counts = sink.rank != nullptr;
	auto may_filter = !filtered;
	const auto skewed = ranks_counts && double(sink.pruning->floor.load(std::memory_order_relaxed)) > mean_count;
	auto decide_later = ranks_counts && sink.count_before_combining < sink.sink_rows &&
	                    (filtered ? slice_bits != 0 : skewed && combined_rows > sink.config.sink_capacity);

	const auto table_rows = decide_later ? sink.config.sink_capacity : combined_rows >> slice_bits;
	const auto capacity_limit = FinalizeCapacityLimit(gstate.context, *partition.data);
	const auto capacity = MinValue<idx_t>(GroupedAggregateHashTable::GetCapacityForCount(table_rows), capacity_limit);
	if (!ht) {
		ht = sink.radix_ht.CreateHT(gstate.context, capacity, 0);
	} else {
		ht->Abandon(capacity);
	}

	partition.combine_chunk_count = partition.data->ChunkCount();
	partition.combined_in_place = true;
	if (ranks_counts) {
		if (!candidates) {
			candidates = std::make_unique<TopCandidates>(*sink.pruning);
		}
		candidates->Reset(partition.data->Count());
		candidates_partition = task_idx;
	}
	GroupedAggregateHashTable::InPlaceCombine combine(*ht, partition.data, partition.alive, radix_bits, ranks_counts);
	if (filtered) {
		combine.UseFilter(*bins);
	}
	if (slice_bits != 0 && !decide_later) {
		combine.Slice(slice_bits);
	}
	const auto start_filter = [&] {
		if (may_filter && 2 * combine.PendingRows() >= combine.UnfinishedRows() &&
		    bins->Prunes(combine.UnfinishedRows(), mean_count)) {
			combine.Filter(*bins);
			may_filter = false;
		}
	};
	start_filter();
	while (combine.Next()) {
		partition.combined_chunks.fetch_add(1, std::memory_order_relaxed);
		if (ranks_counts) {
			candidates->Offer(combine.ChunkGroups(), combine.ChunkRows(), combine.ChunkSize());
		}
		start_filter();
		if (decide_later && combine.PendingRows() != 0 && ht->Count() + STANDARD_VECTOR_SIZE > ht->ResizeThreshold()) {
			decide_later = false;
			candidates->Refresh();
			start_filter();
			const auto kept_rows = [&](const idx_t rows) {
				return may_filter ? rows : bins->KeptRows(rows);
			};
			const auto bits = slice_bits_for(kept_rows(combine.UnfinishedRows()));
			if (bits != 0) {
				combine.Slice(bits);
				candidates->Reset(combine.UnfinishedRows());
			} else {
				const auto needed = MinValue<idx_t>(
				    GroupedAggregateHashTable::GetCapacityForCount(ht->Count() + kept_rows(combine.PendingRows())),
				    capacity_limit);
				if (needed > ht->Capacity()) {
					ht->Resize(needed);
				}
			}
		}
	}
	partition.group_count = combine.Finish();
	if (ranks_counts && partition.group_count <= sink.rank->limit) {
		partition.data->Unpin();
	}
}

void RadixHTLocalSourceState::Finalize(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate) {
	D_ASSERT(task == RadixHTSourceTaskType::FINALIZE);
	D_ASSERT(scan_status != RadixHTScanStatus::IN_PROGRESS);
	auto &partition = *sink.partitions[task_idx];

	// When a partition holds exported states, it gets a fresh HT so that its arena can be
	// released as soon as the partition has been scanned
	const auto imports_states = partition.exported_data != nullptr;
	const auto radix_bits = RadixPartitioning::RadixBitsOfPowerOfTwo(sink.partitions.size());
	const auto max_slice_bits =
	    MinValue(RadixHTConfig::MAXIMUM_FINALIZE_SLICE_BITS,
	             RadixPartitioning::MAX_RADIX_BITS - MinValue(radix_bits, RadixPartitioning::MAX_RADIX_BITS));
	const auto in_place =
	    !imports_states &&
	    absl::c_none_of(sink.radix_ht.GetLayout().GetTypes(),
	                    [](const LogicalType &type) { return TypeVisitor::Contains(type, LogicalTypeId::ARRAY); });
	if (in_place && sink.pruning) {
		CombinePruned(sink, gstate, partition, radix_bits, max_slice_bits);
	} else {
		idx_t slice_bits = 0;
		if (!imports_states && sink.radix_ht.GetLayout().AllConstant()) {
			while ((partition.data->Count() >> slice_bits) > sink.config.sink_capacity && slice_bits < max_slice_bits) {
				slice_bits++;
			}
		}
		const auto fresh_ht = !ht || imports_states;
		if (fresh_ht) {
			// This capacity would always be sufficient for all data
			const auto exported_count = partition.exported_data ? partition.exported_data->Count() : 0;
			const auto capacity =
			    GroupedAggregateHashTable::GetCapacityForCount((partition.data->Count() >> slice_bits) + exported_count);

			// However, we will limit the initial capacity so we don't do a huge over-allocation
			const auto n_threads = TaskScheduler::QueryThreads(gstate.context);
			const auto memory_limit = BufferManager::GetBufferManager(gstate.context).GetMaxMemory();
			const idx_t thread_limit = LossyNumericCast<idx_t>(0.6 * double(memory_limit) / double(n_threads));

			const idx_t size_per_entry = partition.data->SizeInBytes() / MaxValue<idx_t>(partition.data->Count(), 1) +
			                             idx_t(GroupedAggregateHashTable::LOAD_FACTOR * sizeof(ht_entry_t));
			// but not lower than the initial capacity
			const auto capacity_limit =
			    MaxValue(NextPowerOfTwo(thread_limit / size_per_entry), GroupedAggregateHashTable::InitialCapacity());

			ht = sink.radix_ht.CreateHT(gstate.context, MinValue<idx_t>(capacity, capacity_limit), 0);
		} else {
			ht->Abandon();
		}

		// Now combine the uncombined data using this thread's HT
		partition.combine_chunk_count = partition.data->ChunkCount();
		partition.combined_in_place = in_place;
		if (in_place && slice_bits != 0) {
			partition.group_count =
			    ht->CombineSliced(partition.data, partition.alive, radix_bits, slice_bits, &partition.combined_chunks);
		} else if (in_place) {
			partition.alive.Initialize(partition.data->Count());
			partition.group_count = ht->CombineInPlace(*partition.data, partition.alive, 0, &partition.combined_chunks);
		} else {
			ht->Combine(*partition.data, &partition.combined_chunks);
		}
	}
	if (partition.exported_data) {
		// Rebuild the exported states on an arena of their own, one chunk at a time, and combine
		// them like the rest. Combining may steal from the imported states, so the arena lives
		// until the scan is done.
		partition.import_allocator = std::make_shared<ArenaAllocator>(BufferAllocator::Get(gstate.context));
		AggregateStateSpilling::ImportStates(gstate.context, sink.radix_ht.GetLayoutPtr(), *sink.spill_plan,
		                                     *partition.exported_data, *partition.import_allocator,
		                                     [&](TupleDataCollection &imported) { ht->Combine(imported); });
		partition.exported_data.reset();
	}
	partition.finalized = true;

	if (!in_place) {
		// Move the combined data back to the partition
		partition.data = std::make_unique<TupleDataCollection>(BufferManager::GetBufferManager(gstate.context),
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
	const absl::MutexLock guard {sink.lock};
	if (imports_states) {
		// The arena only holds this partition's states, release it once the partition is scanned
		partition.allocator = ht->GetAggregateAllocator();
	} else {
		sink.stored_allocators.emplace_back(ht->GetAggregateAllocator());
	}
	const auto finalizes_done = ++sink.finalize_done;
	D_ASSERT(finalizes_done <= sink.partitions.size());
	if (finalizes_done == sink.partitions.size()) {
		// All finalizes are done, set remaining size to 0
		sink.temporary_memory_state->SetZero();
	}

	// Update partition state
	const absl::MutexLock partition_guard {partition.lock};
	partition.state = AggregatePartitionState::READY_TO_SCAN;
	partition.UnblockTasks();

	// This thread will scan the partition
	task = RadixHTSourceTaskType::SCAN;
	scan_status = RadixHTScanStatus::INIT;
}

void RadixHTLocalSourceState::Scan(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate, DataChunk &chunk) {
	D_ASSERT(task == RadixHTSourceTaskType::SCAN);
	D_ASSERT(scan_status != RadixHTScanStatus::DONE);

	auto &partition = *sink.partitions[task_idx];
	D_ASSERT(partition.state == AggregatePartitionState::READY_TO_SCAN);
	auto &data_collection = *partition.data;

	if (scan_status == RadixHTScanStatus::INIT) {
		scan_status = RadixHTScanStatus::IN_PROGRESS;
		scan_row_offset = 0;
		gstate.started_rows.fetch_add(partition.group_count, std::memory_order_relaxed);
		gstate.started_partitions.fetch_add(1, std::memory_order_relaxed);
		ranked = sink.rank && partition.group_count > sink.rank->limit;
		if (ranked) {
			SelectRanked(sink, gstate, partition);
		} else {
			data_collection.InitializeScan(scan_state,
			                               partition.combined_in_place ? std::vector<column_t>() : gstate.column_ids,
			                               sink.scan_pin_properties);
		}
	}
	if (ranked) {
		ScanRanked(sink, gstate, partition, chunk);
		return;
	}

	const auto group_cols = layout.ColumnCount() - 1;
	auto row_locations = &scan_state.chunk_state.row_locations;
	while (true) {
		if (!data_collection.Scan(scan_state, partition.combined_in_place ? location_chunk : scan_chunk)) {
			if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE) {
				data_collection.Reset();
				partition.allocator.reset();
				partition.import_allocator.reset();
			}
			scan_status = RadixHTScanStatus::DONE;
			const absl::MutexLock guard {sink.lock};
			if (++gstate.task_done == sink.partitions.size()) {
				gstate.finished = true;
			}
			return;
		}
		if (!partition.combined_in_place) {
			break;
		}
		const auto chunk_count = location_chunk.size();
		const auto locations = FlatVector::GetData<data_ptr_t>(scan_state.chunk_state.row_locations);
		const auto alive_locations = FlatVector::GetDataMutable<data_ptr_t>(alive_row_locations);
		const auto alive_data = partition.alive.GetData();
		idx_t alive_count = 0;
		for (idx_t i = 0; i < chunk_count; i++) {
			const auto row = scan_row_offset + i;
			alive_sel.set_index(alive_count, i);
			alive_locations[alive_count] = locations[i];
			alive_count += (alive_data[row / ValidityMask::BITS_PER_VALUE] >> (row % ValidityMask::BITS_PER_VALUE)) & 1;
		}
		scan_row_offset += chunk_count;
		if (alive_count == 0) {
			if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE && layout.HasDestructor()) {
				partition.destroyed_chunks++;
				partition.destroyed_rows = scan_row_offset;
			}
			continue;
		}
		scan_chunk.Reset();
		data_collection.Gather(scan_state.chunk_state.row_locations, alive_sel, alive_count, gstate.column_ids,
		                       scan_chunk, *FlatVector::IncrementalSelectionVector(), alive_cast_vectors);
		scan_chunk.SetChildCardinality(alive_count);
		FlatVector::SetSize(alive_row_locations, alive_count);
		row_locations = &alive_row_locations;
		break;
	}

	gstate.scanned_rows.fetch_add(scan_chunk.size(), std::memory_order_relaxed);

	RowOperations::FinalizeStates(row_state, layout, *row_locations, scan_chunk, group_cols);

	if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE && layout.HasDestructor()) {
		RowOperations::DestroyStates(row_state, layout, *row_locations);
		partition.destroyed_chunks++;
		partition.destroyed_rows = scan_row_offset;
	}

	auto &radix_ht = sink.radix_ht;
	idx_t chunk_index = 0;
	for (auto &entry : radix_ht.grouping_set) {
		chunk.data[entry].Reference(scan_chunk.data[chunk_index++]);
	}
	for (auto null_group : radix_ht.null_groups) {
		ConstantVector::SetNull(chunk.data[null_group], count_t(scan_chunk.size()));
	}
	D_ASSERT(radix_ht.grouping_set.size() + radix_ht.null_groups.size() == radix_ht.op.GroupCount());
	for (idx_t col_idx = 0; col_idx < radix_ht.op.aggregates.size(); col_idx++) {
		chunk.data[radix_ht.op.GroupCount() + col_idx].Reference(
		    scan_chunk.data[radix_ht.group_types.size() + col_idx]);
	}
	D_ASSERT(radix_ht.op.grouping_functions.size() == radix_ht.grouping_values.size());
	for (idx_t i = 0; i < radix_ht.op.grouping_functions.size(); i++) {
		chunk.data[radix_ht.op.GroupCount() + radix_ht.op.aggregates.size() + i].Reference(radix_ht.grouping_values[i],
		                                                                                   count_t(scan_chunk.size()));
	}
	D_ASSERT(chunk.size() != 0);
	if (!sink.group_bound) {
		return;
	}
	if (!bound) {
		bound = std::make_unique<GroupBoundSourceState>(BufferAllocator::Get(gstate.context), radix_ht.group_types,
		                                         *sink.group_bound);
	}
	idx_t kept;
	if (sink.frozen.load(std::memory_order_acquire)) {
		if (!bound->admitted) {
			const absl::MutexLock guard {sink.admission_lock};
			bound->admitted = sink.admitted.get();
		}
		bound->groups.ReferenceColumns(scan_chunk, gstate.column_ids);
		kept = bound->admitted->LookupGroups(bound->groups, bound->lookup_state, bound_sel);
	} else {
		kept = bound->filter.Admit(*sink.group_bound, scan_chunk, bound_sel);
	}
	if (kept == 0) {
		chunk.Reset();
	} else if (kept != chunk.size()) {
		chunk.Slice(bound_sel, kept);
	}
}

void RadixHTLocalSourceState::EndScan(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate,
                                      AggregatePartition &partition) {
	if (sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE) {
		partition.data->Reset();
		partition.allocator.reset();
		partition.import_allocator.reset();
	}
	scan_status = RadixHTScanStatus::DONE;
	const absl::MutexLock guard {sink.lock};
	if (++gstate.task_done == sink.partitions.size()) {
		gstate.finished = true;
	}
}

void RadixHTLocalSourceState::RankRows(GroupRank &rank, RankedRows &ranked, TupleDataCollection &data, Vector &rows,
                                       idx_t count) {
	auto &source = *rank_source;
	FlatVector::SetSize(rows, count_t(count));
	source.chunk.Reset();
	TupleDataCollection::ResetCachedCastVectors(source.gather_state, rank.group_columns);
	for (idx_t i = 0; i < rank.columns.size(); i++) {
		const auto &column = rank.columns[i];
		if (column.aggregate) {
			RowOperations::FinalizeState(row_state, layout, rows, column.index, source.chunk.data[i]);
		} else {
			data.Gather(rows, *FlatVector::IncrementalSelectionVector(), count, rank.group_columns[column.index],
			            source.chunk.data[i], *FlatVector::IncrementalSelectionVector(),
			            source.gather_state.cached_cast_vectors[column.index].get());
		}
	}
	source.chunk.SetChildCardinality(count);
	ranked.Add(rank, source.chunk, FlatVector::GetData<data_ptr_t>(rows));
}

void RadixHTLocalSourceState::PublishFloor(CountPruning &pruning) {
	for (const auto row : rank_source->rows) {
		const auto count = Load<int64_t>(row + pruning.count_offset);
		if (top_counts.size() < pruning.limit) {
			top_counts.push_back(count);
			std::push_heap(top_counts.begin(), top_counts.end(), std::greater<int64_t>());
		} else if (count > top_counts.front()) {
			std::pop_heap(top_counts.begin(), top_counts.end(), std::greater<int64_t>());
			top_counts.back() = count;
			std::push_heap(top_counts.begin(), top_counts.end(), std::greater<int64_t>());
		}
	}
	if (top_counts.size() == pruning.limit) {
		AtomicMax(pruning.floor, top_counts.front(), std::memory_order_relaxed);
	}
}

void RadixHTLocalSourceState::SelectRanked(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate,
                                           AggregatePartition &partition) {
	auto &rank = *sink.rank;
	if (!rank_source) {
		rank_source = std::make_unique<GroupRankSource>(BufferAllocator::Get(gstate.context), rank, layout);
	}
	auto &source = *rank_source;
	source.emitted = 0;
	const auto offered = candidates_partition == task_idx && !candidates->GaveUp();
	candidates_partition = DConstants::INVALID_INDEX;
	idx_t candidate_count = 0;
	if (offered) {
		candidate_count = candidates->Finish();
		gstate.scanned_rows.fetch_add(partition.group_count, std::memory_order_relaxed);
		if (candidate_count <= rank.limit) {
			const auto candidate_rows = candidates->Rows();
			source.rows.assign(candidate_rows, candidate_rows + candidate_count);
			PublishFloor(*sink.pruning);
			return;
		}
	}
	auto ranked = CreateRankedRows(BufferAllocator::Get(gstate.context), rank);
	auto &data_collection = *partition.data;
	if (offered) {
		const auto candidate_rows = candidates->Rows();
		for (idx_t offset = 0; offset < candidate_count; offset += STANDARD_VECTOR_SIZE) {
			const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, candidate_count - offset);
			Vector candidate_vector(LogicalType::POINTER, data_ptr_cast(candidate_rows + offset), count);
			RankRows(rank, *ranked, data_collection, candidate_vector, count);
		}
	} else {
		data_collection.InitializeScan(scan_state, std::vector<column_t>(), TupleDataPinProperties::KEEP_EVERYTHING_PINNED);
		auto &locations = scan_state.chunk_state.row_locations;
		idx_t row_offset = 0;
		while (data_collection.Scan(scan_state, location_chunk)) {
			const auto count = location_chunk.size();
			auto alive_count = count;
			std::reference_wrapper<Vector> rows = locations;
			if (partition.combined_in_place) {
				alive_count = GroupedAggregateHashTable::SelectAlive(
				    partition.alive, row_offset, FlatVector::GetData<data_ptr_t>(locations), count,
				    FlatVector::GetDataMutable<data_ptr_t>(alive_row_locations));
				rows = alive_row_locations;
			}
			row_offset += count;
			if (alive_count == 0) {
				continue;
			}
			gstate.scanned_rows.fetch_add(alive_count, std::memory_order_relaxed);
			RankRows(rank, *ranked, data_collection, rows.get(), alive_count);
		}
	}
	ranked->Finish(rank, source.rows);
	if (sink.pruning) {
		PublishFloor(*sink.pruning);
	}
}

void RadixHTLocalSourceState::ScanRanked(RadixHTGlobalSinkState &sink, RadixHTGlobalSourceState &gstate,
                                         AggregatePartition &partition, DataChunk &chunk) {
	auto &source = *rank_source;
	auto &data_collection = *partition.data;
	const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, source.rows.size() - source.emitted);
	if (count == 0) {
		D_ASSERT(sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE);
		scan_state.Reset();
		if (layout.HasDestructor()) {
			GroupedAggregateHashTable::DestroyStates(row_state, data_collection, 0, 0,
			                                         partition.combined_in_place ? &partition.alive : nullptr);
		}
		EndScan(sink, gstate, partition);
		return;
	}
	Vector ranked_rows(LogicalType::POINTER, data_ptr_cast(source.rows.data() + source.emitted), count);
	source.emitted += count;
	scan_chunk.Reset();
	data_collection.Gather(ranked_rows, *FlatVector::IncrementalSelectionVector(), count, gstate.column_ids, scan_chunk,
	                       *FlatVector::IncrementalSelectionVector(), alive_cast_vectors);
	scan_chunk.SetChildCardinality(count);
	RowOperations::FinalizeStates(row_state, layout, ranked_rows, scan_chunk, layout.ColumnCount() - 1);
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

SourceResultType RadixPartitionedHashTable::GetData(ExecutionContext &context, DataChunk &chunk,
                                                    GlobalSinkState &sink_p, OperatorSourceInput &input) const {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	D_ASSERT(sink.finalized);

	auto &gstate = input.global_state.Cast<RadixHTGlobalSourceState>();
	auto &lstate = input.local_state.Cast<RadixHTLocalSourceState>();
	D_ASSERT(sink.scan_pin_properties == TupleDataPinProperties::UNPIN_AFTER_DONE ||
	         sink.scan_pin_properties == TupleDataPinProperties::DESTROY_AFTER_DONE);

	if (gstate.finished) {
		return SourceResultType::FINISHED;
	}

	if (sink.count_before_combining == 0) {
		if (grouping_set.empty()) {
			// Special case hack to sort out aggregating from empty intermediates for aggregations without groups
			D_ASSERT(chunk.ColumnCount() == null_groups.size() + op.aggregates.size() + op.grouping_functions.size());
			// For each column in the aggregates, set to initial state
			chunk.SetChildCardinality(1);
			for (auto null_group : null_groups) {
				ConstantVector::SetNull(chunk.data[null_group], count_t(1));
			}
			ArenaAllocator allocator(BufferAllocator::Get(context.client));
			for (idx_t i = 0; i < op.aggregates.size(); i++) {
				D_ASSERT(op.aggregates[i]->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
				auto &aggr = op.aggregates[i]->Cast<BoundAggregateExpression>();
				AggregateStateInput state_input(aggr.Function(), aggr.BindInfo().get());
				auto aggr_state =
				    std::make_unique_for_overwrite<data_t[]>(aggr.Function().GetStateSizeCallback()(state_input));
				data_ptr_t state_ptr = aggr_state.get();
				aggr.Function().GetStateInitCallback()(state_input, &state_ptr, 1);

				AggregateFinalizeInputData aggr_input_data(aggr, allocator);
				Vector state_vector(Value::POINTER(CastPointerToValue(aggr_state.get())), count_t(1));
				auto &agg_result = chunk.data[null_groups.size() + i];
				aggr.Function().GetStateFinalizeCallback()(state_vector, aggr_input_data, agg_result, 1, 0);
				FlatVector::SetSize(agg_result, count_t(1));
				if (aggr.Function().HasStateDestructorCallback()) {
					aggr.Function().GetStateDestructorCallback()(state_vector, aggr_input_data, 1);
				}
			}
			// Place the grouping values (all the groups of the grouping_set condensed into a single value)
			// Behind the null groups + aggregates
			for (idx_t i = 0; i < op.grouping_functions.size(); i++) {
				chunk.data[null_groups.size() + op.aggregates.size() + i].Reference(grouping_values[i], count_t(1));
			}
		}
		gstate.finished = true;
		return SourceResultType::FINISHED;
	}

	while (!gstate.finished && chunk.size() == 0) {
		if (lstate.TaskFinished()) {
			const auto res = gstate.AssignTask(sink, lstate, input.interrupt_state);
			if (res != SourceResultType::HAVE_MORE_OUTPUT) {
				D_ASSERT(res == SourceResultType::FINISHED || res == SourceResultType::BLOCKED);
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

ProgressData RadixPartitionedHashTable::GetProgress(ClientContext &, GlobalSinkState &sink_p,
                                                    GlobalSourceState &gstate_p) const {
	auto &sink = sink_p.Cast<RadixHTGlobalSinkState>();
	auto &gstate = gstate_p.Cast<RadixHTGlobalSourceState>();

	// Get partition combine progress, weigh it 2x
	ProgressData progress;
	for (auto &partition : sink.partitions) {
		progress.done += 2.0 * partition->GetCombineProgress();
	}

	// Get scan progress in partitions, weigh it 1x - weigh the partitions whose scan started by the scanned rows
	const auto partition_count = static_cast<double>(sink.partitions.size());
	const auto started_partitions = static_cast<double>(gstate.started_partitions.load(std::memory_order_relaxed));
	const auto started_rows = gstate.started_rows.load(std::memory_order_relaxed);
	const auto scanned_rows = gstate.scanned_rows.load(std::memory_order_relaxed);
	double scanned_partitions = started_partitions;
	if (started_rows > 0) {
		scanned_partitions *=
		    static_cast<double>(MinValue(scanned_rows, started_rows)) / static_cast<double>(started_rows);
	}
	auto scan_progress =
	    gstate.scan_progress.Update(ProgressData {scanned_partitions, MaxValue(partition_count, 1.0), false});
	progress.done += 1.0 * scan_progress.done;

	// Divide by 3x for the weights, and the number of partitions to get a value between 0 and 1 again
	progress.total += 3.0 * partition_count;

	return progress;
}

} // namespace duckdb
