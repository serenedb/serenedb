#include "iresearch/common/sorting/hashed_sort.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/common/sorting/hash_grouping.hpp"
#include "iresearch/common/sorting/partition_key_tracker.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/types/hyperloglog.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/thread_context.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

namespace duckdb {

class ScanPlaces {
public:
	explicit ScanPlaces(std::vector<HashGrouping::Batch> batches);

	void Fill(idx_t row, idx_t count, int64_t *places) const;

private:
	struct Range {
		idx_t begin;
		idx_t place;
	};

	std::vector<Range> ranges;
};

ScanPlaces::ScanPlaces(std::vector<HashGrouping::Batch> batches) {
	absl::c_stable_sort(batches, [](const auto &lhs, const auto &rhs) { return lhs.index < rhs.index; });
	idx_t place = 0;
	ranges.reserve(batches.size());
	for (const auto &batch : batches) {
		ranges.push_back({batch.begin, place});
		place += batch.end - batch.begin;
	}
	absl::c_sort(ranges, [](const Range &lhs, const Range &rhs) { return lhs.begin < rhs.begin; });
}

void ScanPlaces::Fill(idx_t row, const idx_t count, int64_t *places) const {
	const auto after = absl::c_upper_bound(ranges, row, [](const idx_t lhs, const Range &rhs) { return lhs < rhs.begin; });
	auto range = NumericCast<idx_t>(after - ranges.begin()) - 1;
	const auto end = row + count;
	while (row < end) {
		const auto range_end = range + 1 == ranges.size() ? end : MinValue(end, ranges[range + 1].begin);
		for (; row < range_end; ++row) {
			*places++ = NumericCast<int64_t>(ranges[range].place + (row - ranges[range].begin));
		}
		++range;
	}
}

//===--------------------------------------------------------------------===//
// HashedSortGroup
//===--------------------------------------------------------------------===//
class HashedSortGroup {
public:
	HashedSortGroup(Sort &sort, idx_t group_idx) : group_idx(group_idx), count(0), sort(sort) {
	}

	GlobalSinkState &GetSortSink(ClientContext &client);
	GlobalSourceState &GetSortSource(ClientContext &client, InterruptState &interrupt);

	const idx_t group_idx;
	std::atomic<idx_t> count;

	//	Sink
	Sort &sort;
	std::vector<HashGrouping::Batch> batches;
	std::optional<ScanPlaces> places;

	//	Source
	std::unique_ptr<HashGrouping> grouping;
	absl::Mutex scan_lock;
	TupleDataParallelScanState parallel_scan;
	std::atomic<idx_t> next_chunk {0};
	std::unique_ptr<GlobalSourceState> sort_source;
	std::unique_ptr<ColumnDataCollection> direct_column_data;
	std::vector<std::unique_ptr<ColumnDataCollection>> direct_column_fragments;

private:
	GlobalSinkState &SortSink(ClientContext &client) ABSL_EXCLUSIVE_LOCKS_REQUIRED(scan_lock) {
		if (!sort_global) {
			sort_global = sort.GetGlobalSinkState(client);
		}
		return *sort_global;
	}

	std::unique_ptr<GlobalSinkState> sort_global ABSL_GUARDED_BY(scan_lock);
};

GlobalSinkState &HashedSortGroup::GetSortSink(ClientContext &client) {
	absl::MutexLock guard(scan_lock);
	return SortSink(client);
}

GlobalSourceState &HashedSortGroup::GetSortSource(ClientContext &client, InterruptState &interrupt) {
	absl::MutexLock guard(scan_lock);
	if (!sort_source) {
		auto &sort_sink = SortSink(client);
		OperatorSinkFinalizeInput finalize {sort_sink, interrupt};
		sort.Finalize(client, finalize);
		sort_source = sort.GetGlobalSourceState(client, sort_sink);
	}
	return *sort_source;
}

struct HashedSortBatchEnd {
	idx_t batch;
	std::vector<idx_t> rows;
};

class BatchEndSplitter : public PartitionedTupleDataRepartitionKeyTracker {
public:
	BatchEndSplitter(std::vector<HashedSortBatchEnd> &ends_p, const idx_t from_bits_p, const PartitionedTupleData &target_p,
	                 std::unique_ptr<RepartitionKeyTracker> key_tracker_p)
	    : ends(ends_p), from_bits(from_bits_p), target(target_p), key_tracker(std::move(key_tracker_p)) {
		split.reserve(ends.size());
		for (const auto &end : ends) {
			split.emplace_back(end.batch, std::vector<idx_t>(RadixPartitioning::NumberOfPartitions(target.GetRadixBits())));
		}
	}

	void RepartitionChunk(TupleDataCollection &source_partition, TupleDataChunkState &source_chunk,
	                      PartitionedTupleDataAppendState &target_append, const idx_t count) final {
		if (key_tracker) {
			key_tracker->RepartitionChunk(source_partition, source_chunk, target_append, count);
		}
		const auto hashes = FlatVector::GetData<hash_t>(*target_append.utility_vector);
		const auto source = RadixPartitioning::ApplyMask(hashes[0], from_bits);
		if (source != partition) {
			partition = source;
			partition_rows = 0;
			split_count = 0;
		}
		const auto chunk_begin = partition_rows;
		partition_rows += count;
		const auto first = split_count;
		while (split_count < ends.size() && ends[split_count].rows[partition] <= partition_rows) {
			++split_count;
		}
		if (split_count == first) {
			return;
		}

		const auto to_bits = target.GetRadixBits();
		const auto fanout = RadixPartitioning::NumberOfPartitions(to_bits - from_bits);
		const auto offset = partition * fanout;
		const auto last_rows = split[split_count - 1].rows.data();
		for (idx_t i = offset; i < offset + fanout; ++i) {
			last_rows[i] = target.GetRowCount(target_append, i);
		}
		auto row = partition_rows;
		for (auto i = split_count; i-- > first;) {
			const auto rows = split[i].rows.data();
			if (i + 1 < split_count) {
				std::copy_n(split[i + 1].rows.data() + offset, fanout, rows + offset);
			}
			for (const auto end = ends[i].rows[partition]; row > end; --row) {
				--rows[RadixPartitioning::ApplyMask(hashes[row - chunk_begin - 1], to_bits)];
			}
		}
	}

	void Finish() {
		ends = std::move(split);
	}

private:
	std::vector<HashedSortBatchEnd> &ends;
	const idx_t from_bits;
	const PartitionedTupleData &target;
	const std::unique_ptr<RepartitionKeyTracker> key_tracker;
	std::vector<HashedSortBatchEnd> split;
	idx_t partition = DConstants::INVALID_INDEX;
	idx_t partition_rows = 0;
	idx_t split_count = 0;
};

//===--------------------------------------------------------------------===//
// HashedSortGlobalSinkState
//===--------------------------------------------------------------------===//
class HashedSortGlobalSinkState : public GlobalSinkState {
public:
	using HashGroupPtr = std::unique_ptr<HashedSortGroup>;

	using GroupingPartition = std::unique_ptr<PartitionedTupleData>;
	using GroupingAppend = std::unique_ptr<PartitionedTupleDataAppendState>;

	HashedSortGlobalSinkState(ClientContext &client, const HashedSort &hashed_sort);

	// OVER(PARTITION BY...) (hash grouping)
	std::unique_ptr<PartitionedTupleData> CreatePartition(idx_t new_bits) const;
	std::unique_ptr<RepartitionKeyTracker> CreateRepartitionKeyTracker(PartitionKeyTracker &tracker) const;
	void SyncPartitioning(const HashedSortGlobalSinkState &other);
	void UpdateLocalPartition(GroupingPartition &local_partition, GroupingAppend &partition_append,
	                          optional_ptr<PartitionKeyTracker> local_tracker,
	                          std::vector<HashedSortBatchEnd> &batch_ends);
	void CombineLocalPartition(GroupingPartition &local_partition, GroupingAppend &local_append,
	                           optional_ptr<PartitionKeyTracker> local_tracker, const HashBinTracker &local_bins,
	                           std::vector<HashedSortBatchEnd> &batch_ends, idx_t last_batch);
	bool CanBypassSort(idx_t hash_bin) const;
	void ReleasePartition(idx_t hash_bin);

	//! System and query state
	ClientContext &client;
	const HashedSort &hashed_sort;
	BufferManager &buffer_manager;
	Allocator &allocator;
	mutable absl::Mutex lock;

	// OVER(PARTITION BY...) (hash grouping)
	GroupingPartition grouping_data;
	//! Payload plus hash column
	std::shared_ptr<TupleDataLayout> grouping_types_ptr;
	std::unique_ptr<PartitionKeyTracker> single_key_tracker;
	HashBinTracker hash_bins;
	//! The number of radix bits if this partition is being synced with another
	idx_t fixed_bits;

	// OVER(...) (sorting)
	std::vector<HashGroupPtr> hash_groups;

	// Threading
	idx_t max_bits;
	std::atomic<idx_t> count;

private:
	void Rehash(idx_t cardinality);
	void Repartition(GroupingPartition &local_partition, GroupingAppend &local_append,
	                 optional_ptr<PartitionKeyTracker> local_tracker, std::vector<HashedSortBatchEnd> &batch_ends,
	                 idx_t new_bits);
	void AddBatches(idx_t group_idx, idx_t rows, const std::vector<HashedSortBatchEnd> &batch_ends, idx_t last_batch);
};

HashedSortGlobalSinkState::HashedSortGlobalSinkState(ClientContext &client, const HashedSort &hashed_sort)
    : client(client), hashed_sort(hashed_sort), buffer_manager(BufferManager::GetBufferManager(client)),
      allocator(Allocator::Get(client)), fixed_bits(0), max_bits(1), count(0) {
	if (hashed_sort.can_bypass_single_key_sort) {
		single_key_tracker = std::make_unique<PartitionKeyTracker>(allocator, hashed_sort.partition_key_types);
	}

	const auto memory_per_thread = PhysicalOperator::GetMaxThreadMemory(client);
	const auto thread_pages = PreviousPowerOfTwo(memory_per_thread / (4 * buffer_manager.GetBlockAllocSize()));
	while (max_bits < 8 && (thread_pages >> max_bits) > 1) {
		++max_bits;
	}

	grouping_types_ptr = std::make_shared<TupleDataLayout>();
	auto &payload_types = hashed_sort.payload_types;
	auto types = payload_types;
	types.push_back(LogicalType::HASH);
	grouping_types_ptr->Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	Rehash(hashed_sort.estimated_cardinality);
}

std::unique_ptr<PartitionedTupleData> HashedSortGlobalSinkState::CreatePartition(idx_t new_bits) const {
	auto &payload_types = hashed_sort.payload_types;
	const auto hash_col_idx = payload_types.size();
	return std::make_unique<PartitionedTupleData>(buffer_manager, grouping_types_ptr, MemoryTag::WINDOW, new_bits,
	                                       hash_col_idx, client);
}

std::unique_ptr<RepartitionKeyTracker>
HashedSortGlobalSinkState::CreateRepartitionKeyTracker(PartitionKeyTracker &tracker) const {
	return std::make_unique<RepartitionKeyTracker>(allocator, tracker, hashed_sort.partition_key_types,
	                                        hashed_sort.partition_key_ids);
}

void HashedSortGlobalSinkState::Rehash(idx_t cardinality) {
	//	Have we started to combine? Then just live with it.
	if (fixed_bits) {
		return;
	}
	//	Is the average partition size too large?
	const idx_t partition_size = DEFAULT_ROW_GROUP_SIZE;
	const auto bits = grouping_data ? grouping_data->GetRadixBits() : 0;
	auto new_bits = bits ? bits : 4;
	while (new_bits < max_bits && (cardinality / RadixPartitioning::NumberOfPartitions(new_bits)) > partition_size) {
		new_bits = MinValue(new_bits + 2, max_bits);
	}

	// Repartition the grouping data
	if (new_bits != bits) {
		grouping_data = CreatePartition(new_bits);
		if (single_key_tracker) {
			single_key_tracker->Reset(new_bits);
		}
	}
}

void HashedSortGlobalSinkState::Repartition(GroupingPartition &local_partition, GroupingAppend &local_append,
                                            optional_ptr<PartitionKeyTracker> local_tracker,
                                            std::vector<HashedSortBatchEnd> &batch_ends, const idx_t new_bits) {
	auto new_partition = CreatePartition(new_bits);
	local_partition->FlushAppendState(*local_append);
	std::unique_ptr<RepartitionKeyTracker> key_tracker;
	if (local_tracker) {
		local_tracker->Reset(new_bits);
		key_tracker = CreateRepartitionKeyTracker(*local_tracker);
	}
	if (batch_ends.empty()) {
		local_partition->Repartition(client, *new_partition, key_tracker.get());
	} else {
		BatchEndSplitter splitter(batch_ends, local_partition->GetRadixBits(), *new_partition, std::move(key_tracker));
		local_partition->Repartition(client, *new_partition, &splitter);
		splitter.Finish();
	}

	local_partition = std::move(new_partition);
	local_append = std::make_unique<PartitionedTupleDataAppendState>();
	local_partition->InitializeAppendState(*local_append);
}

void HashedSortGlobalSinkState::UpdateLocalPartition(GroupingPartition &local_partition,
                                                     GroupingAppend &partition_append,
                                                     optional_ptr<PartitionKeyTracker> local_tracker,
                                                     std::vector<HashedSortBatchEnd> &batch_ends) {
	// First call: initialize the local partition
	if (!local_partition) {
		absl::MutexLock guard(lock);
		local_partition = CreatePartition(grouping_data->GetRadixBits());
		partition_append = std::make_unique<PartitionedTupleDataAppendState>();
		local_partition->InitializeAppendState(*partition_append);
		if (local_tracker) {
			local_tracker->Reset(local_partition->GetRadixBits());
		}
		return;
	}

	// Check bits under lock, repartition outside lock, then check again
	while (true) {
		idx_t new_bits;
		{
			absl::MutexLock guard(lock);
			Rehash(count);
			new_bits = grouping_data->GetRadixBits();
		}

		if (local_partition->GetRadixBits() == new_bits) {
			return; // Already in sync
		}
		Repartition(local_partition, partition_append, local_tracker, batch_ends, new_bits);
	}
}

void HashedSortGlobalSinkState::SyncPartitioning(const HashedSortGlobalSinkState &other) {
	fixed_bits = other.grouping_data ? other.grouping_data->GetRadixBits() : 0;

	const auto old_bits = grouping_data ? grouping_data->GetRadixBits() : 0;
	if (fixed_bits != old_bits) {
		grouping_data = CreatePartition(fixed_bits);
		if (single_key_tracker) {
			single_key_tracker->Reset(fixed_bits);
		}
	}
}

void HashedSortGlobalSinkState::AddBatches(const idx_t group_idx, const idx_t rows,
                                           const std::vector<HashedSortBatchEnd> &batch_ends,
                                           const idx_t last_batch) {
	auto &batches = hash_groups[group_idx]->batches;
	irs::containers::ReserveMore(batches, batch_ends.size() + 1);
	const auto base = batches.empty() ? 0 : batches.back().end;
	idx_t begin = 0;
	const auto add = [&](const idx_t end, const idx_t batch) {
		if (begin < end) {
			batches.push_back({base + begin, base + end, batch});
			begin = end;
		}
	};
	for (const auto &end : batch_ends) {
		D_ASSERT(end.rows.size() == hash_groups.size());
		add(end.rows[group_idx], end.batch);
	}
	add(rows, last_batch);
}

void HashedSortGlobalSinkState::CombineLocalPartition(GroupingPartition &local_partition, GroupingAppend &local_append,
                                                      optional_ptr<PartitionKeyTracker> local_tracker,
                                                      const HashBinTracker &local_bins,
                                                      std::vector<HashedSortBatchEnd> &batch_ends,
                                                      const idx_t last_batch) {
	if (!local_partition) {
		return;
	}
	local_partition->FlushAppendState(*local_append);

	// Make sure grouping_data doesn't change under us.
	// Combine has an internal mutex, so this is single-threaded anyway.
	absl::MutexLock guard(lock);
	if (local_partition->GetRadixBits() != grouping_data->GetRadixBits()) {
		Repartition(local_partition, local_append, local_tracker, batch_ends, grouping_data->GetRadixBits());
	}
	fixed_bits = true;

	//	We now know the number of hash_groups (some may be empty)
	auto &groups = local_partition->GetPartitions();
	if (hash_groups.empty()) {
		hash_groups.resize(groups.size());
	}

	//	Create missing HashedSortGroups inside the mutex
	for (idx_t group_idx = 0; group_idx < groups.size(); ++group_idx) {
		const auto rows = groups[group_idx]->Count();
		if (!rows) {
			continue;
		}

		auto &hash_group = hash_groups[group_idx];
		if (!hash_group) {
			hash_group = std::make_unique<HashedSortGroup>(*hashed_sort.sort, group_idx);
		}
		if (hashed_sort.group_partitions) {
			AddBatches(group_idx, rows, batch_ends, last_batch);
		}
	}

	//	Combine the thread data into the global data
	if (single_key_tracker && local_tracker) {
		single_key_tracker->Combine(*local_tracker);
	}
	if (hashed_sort.group_partitions) {
		hash_bins.Combine(local_bins, grouping_data->GetRadixBits());
	}
	grouping_data->Combine(*local_partition);
}

bool HashedSortGlobalSinkState::CanBypassSort(idx_t hash_bin) const {
	return single_key_tracker && single_key_tracker->CanBypass(hash_bin);
}

void HashedSortGlobalSinkState::ReleasePartition(idx_t hash_bin) {
	absl::MutexLock guard(hash_groups[hash_bin]->scan_lock);
	grouping_data->GetPartitions()[hash_bin].reset();
}

SinkFinalizeType HashedSort::Finalize(ClientContext &client, OperatorSinkFinalizeInput &finalize) const {
	auto &gsink = finalize.global_state.Cast<HashedSortGlobalSinkState>();

	//	Did we get any data?
	if (!gsink.count) {
		return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
	}

	const auto group_in_memory = group_partitions && !Settings::Get<DebugForceExternalSetting>(client);
	const auto max_group_size = PhysicalOperator::GetMaxThreadMemory(client);
	const auto max_sort_rows =
	    MaxValue<idx_t>(DEFAULT_ROW_GROUP_SIZE, gsink.count / TaskScheduler::QueryThreads(client));

	// OVER(PARTITION BY...)
	auto &partitions = gsink.grouping_data->GetPartitions();
	D_ASSERT(!gsink.hash_groups.empty());
	for (hash_t hash_bin = 0; hash_bin < partitions.size(); ++hash_bin) {
		auto &partition = *partitions[hash_bin];
		if (!partition.Count()) {
			continue;
		}

		auto &hash_group = gsink.hash_groups[hash_bin];
		if (!hash_group) {
			continue;
		}

		if (in_scan_order) {
			hash_group->places.emplace(hash_group->batches);
		}
		if (group_in_memory && partition.SizeInBytes() <= max_group_size) {
			hash_group->grouping =
			    std::make_unique<HashGrouping>(client, *this, partition, std::move(hash_group->batches), max_sort_rows,
			                                   gsink.hash_bins.HasSingleHash(hash_bin));
		}

		// Prepare to scan into the sort
		auto &parallel_scan = hash_group->parallel_scan;
		partition.InitializeScan(parallel_scan, partition_ids);
	}

	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// HashedSortLocalSinkState
//===--------------------------------------------------------------------===//
class HashedSortLocalSinkState : public LocalSinkState {
public:
	using LocalSortStatePtr = std::unique_ptr<LocalSinkState>;
	using GroupingPartition = std::unique_ptr<PartitionedTupleData>;
	using GroupingAppend = std::unique_ptr<PartitionedTupleDataAppendState>;

	HashedSortLocalSinkState(ExecutionContext &context, const HashedSort &hashed_sort);

	//! Global state
	const HashedSort &hashed_sort;
	Allocator &allocator;

	SortPayload payload;
	DataChunk hashed_rows;
	DataChunk partition_keys;

	//! OVER(PARTITION BY...) (hash grouping)
	GroupingPartition local_grouping;
	GroupingAppend grouping_append;
	std::vector<HashedSortBatchEnd> batch_ends;
	idx_t batch = 0;
	HashBinTracker hash_bins;
	std::unique_ptr<PartitionKeyTracker> single_key_tracker;

	//! (optional) HyperLogLog state
	optional_ptr<ParallelHyperLogLogLocalState> hll;
};

HashedSortLocalSinkState::HashedSortLocalSinkState(ExecutionContext &context, const HashedSort &hashed_sort)
    : hashed_sort(hashed_sort), allocator(Allocator::Get(context.client)),
      payload(context.client, hashed_sort.payload_types, hashed_sort.sort_exprs) {
	auto types = hashed_sort.payload_types;
	types.emplace_back(LogicalType::HASH);
	std::vector<bool> is_hash(types.size());
	is_hash.back() = true;
	hashed_rows.Initialize(allocator, types, is_hash);

	if (hashed_sort.can_bypass_single_key_sort) {
		partition_keys.InitializeEmpty(hashed_sort.partition_key_types);
		single_key_tracker = std::make_unique<PartitionKeyTracker>(allocator, hashed_sort.partition_key_types);
	}
}

void HashedSort::Synchronize(ClientContext &client, const GlobalSinkState &source, GlobalSinkState &target) const {
	auto &src = source.Cast<HashedSortGlobalSinkState>();
	auto &tgt = target.Cast<HashedSortGlobalSinkState>();
	tgt.SyncPartitioning(src);
}

SinkNextBatchType HashedSort::NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &batch) const {
	auto &lstate = batch.local_state.Cast<HashedSortLocalSinkState>();
	if (group_partitions && lstate.local_grouping) {
		lstate.batch_ends.emplace_back(lstate.batch, lstate.local_grouping->GetRowCounts(*lstate.grouping_append));
	}
	if (lstate.partition_info.batch_index.IsValid()) {
		lstate.batch = lstate.partition_info.batch_index.GetIndex();
	}
	return SinkNextBatchType::READY;
}

SinkResultType HashedSort::Sink(ExecutionContext &context, DataChunk &input_chunk, OperatorSinkInput &sink) const {
	auto &lstate = sink.local_state.Cast<HashedSortLocalSinkState>();
	return SinkPayload(context, lstate.payload.Compute(input_chunk), sink);
}

SinkResultType HashedSort::SinkPayload(ExecutionContext &context, const DataChunk &payload,
                                       OperatorSinkInput &sink) const {
	auto &gstate = sink.global_state.Cast<HashedSortGlobalSinkState>();
	auto &lstate = sink.local_state.Cast<HashedSortLocalSinkState>();
	const auto count = payload.size();
	gstate.count += count;

	auto &hashed_rows = lstate.hashed_rows;
	hashed_rows.Reset();
	for (idx_t i = 0; i < payload.ColumnCount(); ++i) {
		hashed_rows.data[i].Reference(payload.data[i]);
	}

	// OVER(PARTITION BY...)
	auto &hash_vector = hashed_rows.data.back();
	VectorOperations::Hash(payload.data[partition_key_ids[0]], hash_vector, count);
	for (idx_t i = 1; i < partition_key_count; ++i) {
		VectorOperations::CombineHash(hash_vector, payload.data[partition_key_ids[i]], count);
	}
	hashed_rows.SetChildCardinality(count);

	// Update HLL state with hashes if necessary
	if (lstate.hll) {
		lstate.hll->Update(hash_vector);
	}

	auto &local_grouping = lstate.local_grouping;
	auto &grouping_append = lstate.grouping_append;
	gstate.UpdateLocalPartition(local_grouping, grouping_append, lstate.single_key_tracker.get(), lstate.batch_ends);
	local_grouping->Append(*grouping_append, hashed_rows);
	if (group_partitions) {
		lstate.hash_bins.Update(hash_vector, count, local_grouping->GetRadixBits());
	}
	if (lstate.single_key_tracker) {
		lstate.partition_keys.ReferenceColumns(hashed_rows, partition_key_ids);
		lstate.single_key_tracker->Update(lstate.partition_keys, hash_vector, count);
	}

	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType HashedSort::Combine(ExecutionContext &context, OperatorSinkCombineInput &combine) const {
	auto &gstate = combine.global_state.Cast<HashedSortGlobalSinkState>();
	auto &lstate = combine.local_state.Cast<HashedSortLocalSinkState>();

	// OVER(PARTITION BY...)
	auto &local_grouping = lstate.local_grouping;
	if (!local_grouping) {
		return SinkCombineResultType::FINISHED;
	}

	// Flush our data and lock the bit count
	auto &grouping_append = lstate.grouping_append;
	gstate.CombineLocalPartition(local_grouping, grouping_append, lstate.single_key_tracker.get(), lstate.hash_bins,
	                             lstate.batch_ends, lstate.batch);

	return SinkCombineResultType::FINISHED;
}

namespace {

void BuildDirectColumnData(ClientContext &client, const std::vector<LogicalType> &payload_types,
                           TupleDataCollection &partition, HashedSortGroup &hash_group) {
	DataChunk chunk;
	partition.InitializeScanChunk(hash_group.parallel_scan.scan_state, chunk);
	TupleDataLocalScanState local_scan;
	partition.InitializeScan(local_scan);

	auto local_column_data =
	    std::make_unique<ColumnDataCollection>(client, payload_types, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
	ColumnDataAppendState append_state;
	local_column_data->InitializeAppend(append_state);

	idx_t combined = 0;
	while (partition.Scan(hash_group.parallel_scan, local_scan, chunk)) {
		local_column_data->Append(append_state, chunk);
		combined += chunk.size();
	}

	absl::MutexLock direct_guard(hash_group.scan_lock);
	if (combined) {
		hash_group.direct_column_fragments.emplace_back(std::move(local_column_data));
		hash_group.count += combined;
	}
}

#ifdef D_ASSERT_IS_ENABLED
idx_t ExpectedChunkCount(idx_t count) {
	return (count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
}
#endif

void PackDirectColumnData(HashedSortGroup &hash_group) {
	absl::MutexLock direct_guard(hash_group.scan_lock);
	if (hash_group.direct_column_data) {
		return;
	}

	auto &fragments = hash_group.direct_column_fragments;
	if (fragments.empty()) {
		return;
	}

	auto result = std::move(fragments[0]);

	// Downstream source tasks address hash groups by packed chunk index.
	for (idx_t fragment_idx = 1; fragment_idx < fragments.size(); fragment_idx++) {
		result->Append(*fragments[fragment_idx]);
	}

	D_ASSERT(result->Count() == hash_group.count);
	D_ASSERT(result->ChunkCount() == ExpectedChunkCount(hash_group.count));
	hash_group.direct_column_data = std::move(result);
	fragments.clear();
}

} // namespace

void HashedSort::SortColumnData(ExecutionContext &context, hash_t hash_bin, OperatorSinkFinalizeInput &finalize) const {
	auto &gstate = finalize.global_state.Cast<HashedSortGlobalSinkState>();

	//	Loop over the partitions and add them to each hash group's global sort state
	auto &partitions = gstate.grouping_data->GetPartitions();
	if (hash_bin >= partitions.size()) {
		return;
	}

	auto &partition = *partitions[hash_bin];
	if (!partition.Count()) {
		return;
	}

	auto &hash_group = *gstate.hash_groups[hash_bin];

	if (hash_group.grouping && hash_group.grouping->Run()) {
		return;
	}

	if (gstate.CanBypassSort(hash_bin)) {
		BuildDirectColumnData(context.client, payload_types, partition, hash_group);
		return;
	}

	static constexpr idx_t SCAN_CHUNKS = 16;
	auto &sort_global = hash_group.GetSortSink(context.client);
	std::unique_ptr<LocalSinkState> sort_local;
	TupleDataScanState scan;
	DataChunk chunk;
	DataChunk placed;
	const auto chunks = partition.ChunkCount();
	idx_t combined = 0;
	while (true) {
		const auto begin = hash_group.next_chunk.fetch_add(SCAN_CHUNKS);
		if (begin >= chunks) {
			break;
		}
		if (!sort_local) {
			sort_local = sort->GetLocalSinkState(context, sort_global);
			partition.InitializeScan(scan, partition_ids);
			partition.InitializeScanChunk(scan, chunk);
			if (in_scan_order) {
				auto types = payload_types;
				types.push_back(LogicalType::BIGINT);
				std::vector<bool> is_place(types.size());
				is_place.back() = true;
				placed.Initialize(gstate.allocator, types, is_place);
			}
		}
		OperatorSinkInput sink {sort_global, *sort_local, finalize.interrupt_state};
		auto row = partition.Seek(scan, begin);
		for (idx_t i = begin; i < MinValue(begin + SCAN_CHUNKS, chunks); ++i) {
			partition.Scan(scan, chunk);
			if (in_scan_order) {
				placed.Reset();
				for (idx_t column = 0; column < chunk.ColumnCount(); ++column) {
					placed.data[column].Reference(chunk.data[column]);
				}
				hash_group.places->Fill(row, chunk.size(),
				                        FlatVector::GetDataMutable<int64_t>(placed.data.back()));
				placed.SetChildCardinality(chunk.size());
			}
			sort->Sink(context, in_scan_order ? placed : chunk, sink);
			row += chunk.size();
			combined += chunk.size();
		}
	}
	if (!sort_local) {
		return;
	}
	OperatorSinkCombineInput combine {sort_global, *sort_local, finalize.interrupt_state};
	sort->Combine(context, combine);
	hash_group.count += combined;
}

//===--------------------------------------------------------------------===//
// HashedSortGlobalSourceState
//===--------------------------------------------------------------------===//
class HashedSortGlobalSourceState : public GlobalSourceState {
public:
	using HashGroupPtr = std::unique_ptr<ColumnDataCollection>;
	using ChunkRow = HashedSort::ChunkRow;
	using ChunkRows = HashedSort::ChunkRows;

	HashedSortGlobalSourceState(ClientContext &client, HashedSortGlobalSinkState &gsink);

	HashedSortGlobalSinkState &gsink;
	ChunkRows chunk_rows;
};

HashedSortGlobalSourceState::HashedSortGlobalSourceState(ClientContext &client, HashedSortGlobalSinkState &gsink)
    : gsink(gsink) {
	if (!gsink.count) {
		return;
	}

	auto &partitions = gsink.grouping_data->GetPartitions();
	chunk_rows.reserve(partitions.size());
	for (hash_t hash_bin = 0; hash_bin < partitions.size(); ++hash_bin) {
		ChunkRow chunk_row;

		auto &hash_group = gsink.hash_groups[hash_bin];
		if (hash_group) {
			chunk_row.count = partitions[hash_bin]->Count();
			chunk_row.chunks = (chunk_row.count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
		}

		chunk_rows.emplace_back(chunk_row);
	}
}

//===--------------------------------------------------------------------===//
// HashedSort
//===--------------------------------------------------------------------===//
void HashedSort::GenerateOrderings(Orders &partitions, Orders &orders,
                                   const std::vector<std::unique_ptr<Expression>> &partition_bys, const Orders &order_bys,
                                   const std::vector<std::unique_ptr<BaseStatistics>> &partition_stats) {
	// we sort by both 1) partition by expression list and 2) order by expressions
	const auto partition_cols = partition_bys.size();
	for (idx_t prt_idx = 0; prt_idx < partition_cols; prt_idx++) {
		auto &pexpr = partition_bys[prt_idx];

		if (partition_stats.empty() || !partition_stats[prt_idx]) {
			orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_FIRST, pexpr->Copy(), nullptr);
		} else {
			orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_FIRST, pexpr->Copy(),
			                    partition_stats[prt_idx]->ToUnique());
		}
		partitions.emplace_back(orders.back().Copy());
	}

	for (const auto &order : order_bys) {
		orders.emplace_back(order.Copy());
	}
}

HashedSort::HashedSort(ClientContext &client, const std::vector<std::unique_ptr<Expression>> &partition_bys,
                       const std::vector<BoundOrderByNode> &order_bys, const Types &input_types,
                       const std::vector<std::unique_ptr<BaseStatistics>> &partition_stats, idx_t estimated_cardinality,
                       bool group_partitions)
    : SortStrategy(input_types), estimated_cardinality(estimated_cardinality), group_partitions(group_partitions),
      in_scan_order(group_partitions && order_bys.empty()) {
	GenerateOrderings(partitions, orders, partition_bys, order_bys, partition_stats);
	partition_key_count = partitions.size();
	can_bypass_single_key_sort = partition_key_count > 0 && order_bys.empty() && !group_partitions;
	partition_key_types.reserve(partition_key_count);
	for (idx_t key_idx = 0; key_idx < partition_key_count; key_idx++) {
		partition_key_types.push_back(partitions[key_idx].expression->GetReturnType());
	}

	AddSortColumns(orders);
	partition_key_ids.reserve(partition_key_count);
	for (idx_t key_idx = 0; key_idx < partition_key_count; key_idx++) {
		partition_key_ids.push_back(sort_ids[key_idx]);
	}

	// Remember the full set of materialised partition columns
	partition_ids.reserve(payload_types.size());
	for (column_t i = 0; i < payload_types.size(); ++i) {
		partition_ids.emplace_back(i);
	}

	sort = CreateSort(client, orders, in_scan_order);
}

std::unique_ptr<GlobalSinkState> HashedSort::GetGlobalSinkState(ClientContext &client) const {
	return std::make_unique<HashedSortGlobalSinkState>(client, *this);
}

std::unique_ptr<LocalSinkState> HashedSort::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<HashedSortLocalSinkState>(context, *this);
}

void HashedSort::RegisterHyperLogLog(LocalSinkState &local_state, ParallelHyperLogLogLocalState &hll_state) const {
	auto &lstate = local_state.Cast<HashedSortLocalSinkState>();
	lstate.hll = hll_state;
}

std::unique_ptr<GlobalSourceState> HashedSort::GetGlobalSourceState(ClientContext &client, GlobalSinkState &sink) const {
	return std::make_unique<HashedSortGlobalSourceState>(client, sink.Cast<HashedSortGlobalSinkState>());
}

const HashedSort::ChunkRows &HashedSort::GetHashGroups(GlobalSourceState &gstate) const {
	auto &gsource = gstate.Cast<HashedSortGlobalSourceState>();
	return gsource.chunk_rows;
}

SourceResultType HashedSort::MaterializeColumnData(ExecutionContext &context, idx_t hash_bin,
                                                   OperatorSourceInput &source) const {
	auto &gsource = source.global_state.Cast<HashedSortGlobalSourceState>();
	auto &gsink = gsource.gsink;
	auto &hash_group = *gsink.hash_groups[hash_bin];
	gsink.ReleasePartition(hash_bin);

	if (hash_group.grouping && hash_group.grouping->result) {
		return SourceResultType::FINISHED;
	}

	if (gsink.CanBypassSort(hash_bin)) {
		PackDirectColumnData(hash_group);
		return SourceResultType::FINISHED;
	}

	auto &sort_global = hash_group.GetSortSource(context.client, source.interrupt_state);
	auto sort_local = sort->GetLocalSourceState(context, sort_global);
	OperatorSourceInput input {sort_global, *sort_local, source.interrupt_state};
	return sort->MaterializeColumnData(context, input);
}

HashedSort::HashGroupPtr HashedSort::GetColumnData(idx_t hash_bin, OperatorSourceInput &source) const {
	auto &gsource = source.global_state.Cast<HashedSortGlobalSourceState>();
	auto &gsink = gsource.gsink;
	auto &hash_group = *gsink.hash_groups[hash_bin];

	if (hash_group.grouping && hash_group.grouping->result) {
		return std::move(hash_group.grouping->result);
	}

	if (gsink.CanBypassSort(hash_bin)) {
		auto result = std::move(hash_group.direct_column_data);
		if (result && result->Count() == hash_group.count) {
			return result;
		}
		return nullptr;
	}

	auto &sort = hash_group.sort;
	auto &sort_global = *hash_group.sort_source;

	OperatorSourceInput input {sort_global, source.local_state, source.interrupt_state};
	auto result = sort.GetColumnData(input);
	hash_group.sort_source.reset();

	//	Just because MaterializeColumnData returned FINISHED doesn't mean that the same thread will
	//	get the result...
	if (result && result->Count() == hash_group.count) {
		return result;
	}

	return nullptr;
}

std::vector<idx_t> HashedSort::GetPartitionBegins(idx_t hash_bin, OperatorSourceInput &source) const {
	auto &gsource = source.global_state.Cast<HashedSortGlobalSourceState>();
	auto &hash_group = *gsource.gsink.hash_groups[hash_bin];
	return hash_group.grouping ? std::move(hash_group.grouping->partition_begins) : std::vector<idx_t>();
}

SortStrategy::SortedGroup HashedSort::GetSortedGroup(idx_t hash_bin, GlobalSinkState &gstate) const {
	auto &gsink = gstate.Cast<HashedSortGlobalSinkState>();
	D_ASSERT(!gsink.CanBypassSort(hash_bin));
	gsink.ReleasePartition(hash_bin);
	return {*sort, gsink.hash_groups[hash_bin]->GetSortSink(gsink.client), partition_key_count};
}

} // namespace duckdb
