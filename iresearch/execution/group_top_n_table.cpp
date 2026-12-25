#include "iresearch/execution/group_top_n_table.hpp"

#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/partitioned_tuple_data.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/group_limits.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "iresearch/utils/cache_sizes.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/number_of_cores.hpp"
#include "iresearch/utils/parallel_for.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <deque>
#include <limits>
#include <numeric>
#include <optional>
#include <span>

namespace duckdb {

namespace {

idx_t MemoryPerGroup(const GroupedAggregateData &data, const TupleDataLayout &layout) {
	static constexpr idx_t ROWS_PER_GROUP = 4;
	static constexpr idx_t UNKNOWN_TEXT = 128;
	auto bytes = ROWS_PER_GROUP * (layout.GetRowWidth() + sizeof(ht_entry_t));
	for (idx_t i = 0; i < data.groups.size(); i++) {
		if (data.groups[i]->GetReturnType().InternalType() != PhysicalType::VARCHAR) {
			continue;
		}
		const auto stats = data.group_stats.empty() ? nullptr : data.group_stats[i].get();
		bytes += stats && StringStats::HasMaxStringLength(*stats) ? StringStats::MaxStringLength(*stats) : UNKNOWN_TEXT;
	}
	return bytes;
}

bool HoldsStatesApart(const TupleDataLayout &layout, const ArenaAllocator &allocator) {
	return layout.HasDestructor() || allocator.SizeInBytes() != 0;
}

struct KeptGroups {
	~KeptGroups() {
		if (data) {
			GroupedAggregateHashTable::DestroyStates(*data);
		}
	}

	const TupleDataCollection &Groups() const {
		return *data->GetPartitions()[0];
	}
	bool HoldsStatesApart() const {
		return duckdb::HoldsStatesApart(data->GetLayout(), *allocator);
	}
	void Partition(idx_t hash_offset, idx_t radix_bits);
	std::span<const data_ptr_t> RowsOf(idx_t part, idx_t parts) const;

	std::shared_ptr<ArenaAllocator> allocator;
	std::unique_ptr<PartitionedTupleData> data;
	std::string first_key;
	irs::Published<std::string>::Reader bound;
	std::vector<data_ptr_t> rows;
	std::vector<idx_t> partition_ends;
};

void KeptGroups::Partition(const idx_t hash_offset, const idx_t radix_bits) {
	partition_ends.assign(RadixPartitioning::NumberOfPartitions(radix_bits), 0);
	irs::ScratchVector<uint16_t> partitions(rows.size());
	for (idx_t i = 0; i < rows.size(); i++) {
		const auto partition = RadixPartitioning::ApplyMask(Load<hash_t>(rows[i] + hash_offset), radix_bits);
		partitions[i] = UnsafeNumericCast<uint16_t>(partition);
		partition_ends[partition]++;
	}
	std::exclusive_scan(partition_ends.begin(), partition_ends.end(), partition_ends.begin(), idx_t(0));
	std::vector<data_ptr_t> partitioned(rows.size());
	for (idx_t i = 0; i < rows.size(); i++) {
		partitioned[partition_ends[partitions[i]]++] = rows[i];
	}
	rows = std::move(partitioned);
}

std::span<const data_ptr_t> KeptGroups::RowsOf(const idx_t part, const idx_t parts) const {
	const bool is_partitioned = !partition_ends.empty();
	const auto row_at = [&](const idx_t position) {
		const auto cut = position * (is_partitioned ? partition_ends.size() : rows.size()) / parts;
		return !is_partitioned || cut == 0 ? cut : partition_ends[cut - 1];
	};
	const auto begin = row_at(part);
	return std::span(rows).subspan(begin, row_at(part + 1) - begin);
}

class GroupTopNRun {
public:
	GroupTopNRun(ClientContext &context, const GroupTopNTable &top_n, irs::GroupBound &bound);

	void Sink(irs::GroupsInBound &groups, const std::vector<idx_t> &filter);
	idx_t SharableBytes() const;
	std::unique_ptr<KeptGroups> Finish();

private:
	std::unique_ptr<GroupedAggregateHashTable> CreateTable() const;
	void Grow();
	void MakeRoom();
	void Clean();
	void DropGroups();
	void MoveRows(std::vector<data_ptr_t> &rows, idx_t capacity);

	ClientContext &context;
	const GroupTopNTable &top_n;
	const irs::GroupBound &bound;
	irs::BoundedGroups bounded;
	std::unique_ptr<GroupedAggregateHashTable> table;
	idx_t lookups = 0;
};

GroupTopNRun::GroupTopNRun(ClientContext &context_p, const GroupTopNTable &top_n_p, irs::GroupBound &bound_p)
    : context(context_p), top_n(top_n_p), bound(bound_p),
      bounded(BufferAllocator::Get(context), bound_p, TaskScheduler::QueryThreads(context)),
      table(CreateTable()) {
}

std::unique_ptr<GroupedAggregateHashTable> GroupTopNRun::CreateTable() const {
	static constexpr idx_t DEAD_GROUP_FACTOR = 2;
	const auto groups = DEAD_GROUP_FACTOR * (std::min<idx_t>(bound.limit, STANDARD_VECTOR_SIZE) + STANDARD_VECTOR_SIZE);
	return top_n.CreateHT(context, GroupedAggregateHashTable::GetCapacityForCount(groups), 0);
}

void GroupTopNRun::Sink(irs::GroupsInBound &groups, const std::vector<idx_t> &filter) {
	const auto count = groups.Count();
	const auto is_full = table->Count() + count > table->ResizeThreshold();
	if (!bound.boundary.Key().HasValue()) {
		if (is_full) {
			Grow();
		}
	} else if (is_full) {
		MakeRoom();
	} else {
		Clean();
	}
	lookups += count;
	bounded.AddTo(*table, groups, filter);
}

idx_t GroupTopNRun::SharableBytes() const {
	const auto &layout = table->GetLayout();
	if (HoldsStatesApart(layout, *table->GetAggregateAllocator())) {
		return 0;
	}
	const auto groups = std::min<idx_t>(std::bit_ceil(table->Count()), bound.limit);
	const auto slots = std::min(table->Capacity() * sizeof(ht_entry_t), groups * ABSL_CACHELINE_SIZE);
	return slots + groups * layout.GetRowWidth();
}

void GroupTopNRun::Grow() {
	static constexpr idx_t MOST_GROWTH = 4;
	const auto least = 2 * table->Capacity();
	const auto wanted = GroupedAggregateHashTable::GetCapacityForCount(bound.limit + STANDARD_VECTOR_SIZE);
	table->Resize(std::clamp(wanted, least, MOST_GROWTH * table->Capacity()));
}

void GroupTopNRun::MakeRoom() {
	lookups = 0;
	bounded.ReadNewGroups(*table);
	if (bounded.KeptPart(*table) > 0.5) {
		table->Resize(2 * table->Capacity());
	} else {
		DropGroups();
	}
}

void GroupTopNRun::Clean() {
	static constexpr idx_t LOOKUPS_PER_GROUP = 4;
	static constexpr idx_t SLOTS_PER_GROUP = 3;
	if (lookups < LOOKUPS_PER_GROUP * table->Count() || SLOTS_PER_GROUP * table->Count() < table->Capacity()) {
		return;
	}
	lookups = 0;
	bounded.ReadNewGroups(*table);
	if (bounded.KeptPart(*table) < 0.75) {
		DropGroups();
	}
}

void GroupTopNRun::DropGroups() {
	auto best = bounded.BestRows(*table);
	if (table->GetMaterializedCount() < 2 * table->Capacity()) {
		table->KeepRows(best.data(), best.size());
	} else {
		MoveRows(best, table->Capacity());
		bounded.MovedTo(best);
	}
}

void GroupTopNRun::MoveRows(std::vector<data_ptr_t> &rows, const idx_t capacity) {
	if (table->GetAggregateAllocator()->SizeInBytes() == 0) {
		TupleDataChunkState moved;
		table->CompactRows(moved, rows.data(), rows.size());
	} else {
		auto copy = top_n.CreateHT(context, capacity, 0);
		copy->CopyRows(*table, rows.data(), rows.size());
		table = std::move(copy);
	}
}

std::unique_ptr<KeptGroups> GroupTopNRun::Finish() {
	static constexpr idx_t FEW_ROWS = 4 * STANDARD_VECTOR_SIZE;
	auto first_key = bounded.Finish(*table);
	if (table->Count() == 0 || !bound.Contains(first_key)) {
		return nullptr;
	}
	auto kept = std::make_unique<KeptGroups>();
	kept->first_key = std::move(first_key);
	kept->bound.Refresh(bound.boundary.Key());
	kept->rows = bounded.BestRows(*table);
	if (bound.limit > STANDARD_VECTOR_SIZE && table->GetMaterializedCount() > 2 * kept->rows.size() + FEW_ROWS) {
		MoveRows(kept->rows, GroupedAggregateHashTable::GetCapacityForCount(kept->rows.size()));
	}
	kept->allocator = table->GetAggregateAllocator();
	kept->data = table->TakePinnedData();
	return kept;
}

struct ABSL_CACHELINE_ALIGNED SharedRun {
	absl::Mutex lock;
	std::unique_ptr<GroupTopNRun> run ABSL_GUARDED_BY(lock);
	idx_t thread_count ABSL_GUARDED_BY(lock) = 0;
};

struct TopGroups {
	std::vector<data_ptr_t> rows;
	bool is_merged = false;
};

class GroupTopNGlobalSinkState : public GlobalSinkState {
public:
	GroupTopNGlobalSinkState(ClientContext &context, const GroupTopNTable &top_n)
	    : bound(BufferAllocator::Get(context), top_n.group_types, top_n.op.group_limit),
	      threads(TaskScheduler::QueryThreads(context)), radix_bits(RadixBitsFor(threads)),
	      cores(NumericCast<idx_t>(irs::CountCoresOfAffinity())) {
		if (bound.limit > STANDARD_VECTOR_SIZE) {
			temporary_memory_state = TemporaryMemoryManager::Get(context).Register(context);
			Reserve(context, top_n);
		}
	}

	void Reserve(ClientContext &context, const GroupTopNTable &top_n);
	void Clear(ClientContext &context, const GroupTopNTable &top_n, idx_t thread_count);
	void Release();
	idx_t AddThread();
	void NoteRun(idx_t bytes);
	idx_t PlacesFor(idx_t run_bytes) const;
	idx_t PlaceOf(idx_t thread, idx_t places);
	SharedRun &SharedRunAt(idx_t place);
	void KeepRunsLeft(ClientContext &context, const GroupTopNTable &top_n);
	void Add(std::unique_ptr<KeptGroups> run);
	void Collect(ClientContext &context, const GroupTopNTable &top_n, std::unique_ptr<KeptGroups> run);
	void Keep(ClientContext &context, const GroupTopNTable &top_n, GroupTopNRun &run);
	void Split(ClientContext &context, idx_t hash_offset);
	void Sort(ClientContext &context, const GroupTopNTable &top_n);

	std::unique_ptr<TemporaryMemoryState> temporary_memory_state;
	irs::GroupBound bound;
	idx_t threads;
	idx_t radix_bits;
	std::vector<std::shared_ptr<ArenaAllocator>> allocators;
	std::vector<std::unique_ptr<KeptGroups>> runs;
	irs::PairwiseMerge<std::vector<data_ptr_t>> collected;
	std::vector<TopGroups> parts;
	idx_t row_count = 0;
	bool may_exceed_bound = false;
	std::atomic<idx_t> largest_run {0};

private:
	static idx_t RadixBitsFor(const idx_t threads) {
		static constexpr idx_t PARTITIONS_PER_THREAD = 4;
		return std::clamp<idx_t>(std::bit_width(PARTITIONS_PER_THREAD * threads - 1), 4, 10);
	}

	const idx_t cores;
	std::vector<size_t> cpu_ranks ABSL_GUARDED_BY(lock);
	std::deque<SharedRun> shared_runs ABSL_GUARDED_BY(lock);
};

class GroupMerger {
public:
	GroupMerger(ClientContext &context_p, const GroupTopNTable &top_n_p, GroupTopNGlobalSinkState &sink_p)
	    : context(context_p), top_n(top_n_p), sink(sink_p), filter(BufferAllocator::Get(context), sink.bound) {
	}

	void Cut(const TupleDataCollection &groups, std::vector<data_ptr_t> &rows) {
		filter.Keep(groups, rows);
	}
	void Merge(const TupleDataCollection &groups, std::vector<data_ptr_t> &rows, idx_t most_groups);
	idx_t MergePart(idx_t part);

private:
	ClientContext &context;
	const GroupTopNTable &top_n;
	GroupTopNGlobalSinkState &sink;
	irs::GroupBoundFilter filter;
	std::unique_ptr<GroupedAggregateHashTable> table;
};

void GroupMerger::Merge(const TupleDataCollection &groups, std::vector<data_ptr_t> &rows, const idx_t most_groups) {
	const auto capacity = GroupedAggregateHashTable::GetCapacityForCount(std::min<idx_t>(rows.size(), most_groups));
	if (table) {
		table->Abandon(capacity);
	} else {
		table = top_n.CreateHT(context, capacity, 0);
		const absl::MutexLock guard {sink.lock};
		sink.allocators.push_back(table->GetAggregateAllocator());
	}
	table->MergeRows(groups, rows);
}

idx_t GroupMerger::MergePart(const idx_t part) {
	auto &merged = sink.parts[part].rows;
	idx_t run_count = 0;
	for (const auto &run : sink.runs) {
		const auto added = run->RowsOf(part, sink.parts.size());
		merged.insert(merged.end(), added.begin(), added.end());
		run_count += !added.empty();
	}
	const auto row_count = merged.size();
	const auto &groups = sink.runs[0]->Groups();
	if (sink.may_exceed_bound) {
		Cut(groups, merged);
	}
	if (run_count > 1) {
		Merge(groups, merged, 2 * sink.bound.limit / sink.parts.size());
	}
	sink.parts[part].is_merged = true;
	return row_count - merged.size();
}

void GroupTopNGlobalSinkState::Reserve(ClientContext &context, const GroupTopNTable &top_n) {
	if (temporary_memory_state) {
		temporary_memory_state->SetRemainingSizeAndUpdateReservation(
		    context, threads * bound.limit * MemoryPerGroup(top_n.op, top_n.GetLayout()));
	}
}

void GroupTopNGlobalSinkState::Release() {
	const absl::MutexLock guard {lock};
	shared_runs.clear();
	cpu_ranks.clear();
	for (auto &part : parts) {
		part.rows = {};
	}
	runs.clear();
	allocators.clear();
}

void GroupTopNGlobalSinkState::Clear(ClientContext &context, const GroupTopNTable &top_n, const idx_t thread_count) {
	Release();
	parts.clear();
	collected.Take();
	row_count = 0;
	may_exceed_bound = false;
	largest_run.store(0, std::memory_order_relaxed);
	threads = thread_count;
	radix_bits = RadixBitsFor(threads);
	bound.Reset();
	Reserve(context, top_n);
}

idx_t GroupTopNGlobalSinkState::AddThread() {
	const absl::MutexLock guard {lock};
	cpu_ranks.push_back(irs::CurrentCpuRank());
	return cpu_ranks.size() - 1;
}

void GroupTopNGlobalSinkState::NoteRun(const idx_t bytes) {
	auto largest = largest_run.load(std::memory_order_relaxed);
	while (bytes > largest && !largest_run.compare_exchange_weak(largest, bytes, std::memory_order_relaxed)) {
	}
}

idx_t GroupTopNGlobalSinkState::PlacesFor(const idx_t run_bytes) const {
	static constexpr idx_t LEAST_THREADS_PER_RUN = 2;
	static constexpr idx_t LEAST_SHARE_OF_CORES = 4;
	if (run_bytes <= irs::kOwnCache / 2) {
		return std::numeric_limits<idx_t>::max();
	}
	const auto fitting = irs::math::DivCeil64(cores * irs::kCacheOfCore, run_bytes);
	const auto gains = fitting * LEAST_THREADS_PER_RUN <= threads && fitting * LEAST_SHARE_OF_CORES >= cores;
	return gains ? std::min<idx_t>(fitting, cores) : cores;
}

idx_t GroupTopNGlobalSinkState::PlaceOf(const idx_t thread, const idx_t places) {
	const absl::MutexLock guard {lock};
	if (cpu_ranks.size() <= places) {
		return thread;
	}
	idx_t threads_before = 0;
	for (idx_t other = 0; other < cpu_ranks.size(); other++) {
		threads_before += std::pair(cpu_ranks[other], other) < std::pair(cpu_ranks[thread], thread);
	}
	return threads_before * places / cpu_ranks.size();
}

SharedRun &GroupTopNGlobalSinkState::SharedRunAt(const idx_t place) {
	const absl::MutexLock guard {lock};
	while (shared_runs.size() <= place) {
		shared_runs.emplace_back();
	}
	return shared_runs[place];
}

void GroupTopNGlobalSinkState::Add(std::unique_ptr<KeptGroups> run) {
	const absl::MutexLock guard {lock};
	runs.push_back(std::move(run));
}

void GroupTopNGlobalSinkState::Collect(ClientContext &context, const GroupTopNTable &top_n,
                                       std::unique_ptr<KeptGroups> run) {
	auto rows = std::move(run->rows);
	const auto &groups = run->Groups();
	{
		const absl::MutexLock guard {lock};
		runs.push_back(std::move(run));
	}
	if (rows.empty()) {
		return;
	}
	std::optional<GroupMerger> merger;
	collected.Add(std::move(rows), [&](std::vector<data_ptr_t> &best, const std::vector<data_ptr_t> &other) {
		best.insert(best.end(), other.begin(), other.end());
		if (!merger) {
			merger.emplace(context, top_n, *this);
		}
		merger->Cut(groups, best);
		merger->Merge(groups, best, 2 * bound.limit);
	});
}

void GroupTopNGlobalSinkState::Split(ClientContext &context, const idx_t hash_offset) {
	auto best = collected.Take();
	static constexpr idx_t ROWS_PER_PART = 512;
	const auto are_states_apart = absl::c_any_of(runs, [](const auto &run) { return run->HoldsStatesApart(); });
	const auto rows_per_part = are_states_apart ? 1 : ROWS_PER_PART;
	if (!best.empty()) {
		auto run = std::make_unique<KeptGroups>();
		run->bound.Refresh(bound.boundary.Key());
		irs::GroupBoundFilter(BufferAllocator::Get(context), bound).Keep(runs[0]->Groups(), best);
		run->rows = std::move(best);
		Add(std::move(run));
	}
	std::erase_if(runs, [&](const auto &run) { return !run->rows.empty() && !bound.Contains(run->first_key); });
	for (const auto &run : runs) {
		if (runs.size() > 1 && !run->rows.empty() && run->partition_ends.empty()) {
			run->Partition(hash_offset, radix_bits);
		}
		row_count += run->rows.size();
		may_exceed_bound = may_exceed_bound || (!run->rows.empty() && !run->bound.IsNewest(bound.boundary.Key()));
	}
	parts.resize(std::clamp<idx_t>(row_count / rows_per_part, row_count == 0 ? 0 : 1,
	                               RadixPartitioning::NumberOfPartitions(radix_bits)));
}

void GroupTopNGlobalSinkState::Sort(ClientContext &context, const GroupTopNTable &top_n) {
	if (parts.empty()) {
		return;
	}
	const auto has_rows = [](const auto &run) {
		return !run->rows.empty();
	};
	const idx_t run_count = absl::c_count_if(runs, has_rows);
	std::vector<data_ptr_t> rows;
	if (run_count == 1 && !may_exceed_bound) {
		rows = std::move((*absl::c_find_if(runs, has_rows))->rows);
	} else {
		std::atomic<idx_t> next_part {0};
		const auto workers = irs::QueryWorkers(context);
		irs::ParallelFor(workers, std::min(workers.width, parts.size()), [&](idx_t) {
			GroupMerger merger(context, top_n, *this);
			for (idx_t part; (part = next_part.fetch_add(1, std::memory_order_relaxed)) < parts.size();) {
				merger.MergePart(part);
			}
		});
		for (const auto &part : parts) {
			rows.insert(rows.end(), part.rows.begin(), part.rows.end());
		}
	}
	rows = irs::FirstRows(context, bound, runs[0]->Groups(), rows);
	rows.erase(rows.begin(), rows.begin() + std::min<idx_t>(top_n.Offset(), rows.size()));
	row_count = rows.size();
	parts.clear();
	parts.push_back({std::move(rows), true});
}

void GroupTopNGlobalSinkState::Keep(ClientContext &context, const GroupTopNTable &top_n, GroupTopNRun &run) {
	auto kept = run.Finish();
	if (!kept) {
		return;
	}
	if (kept->HoldsStatesApart() && kept->rows.size() * std::bit_width(threads) <= threads) {
		Collect(context, top_n, std::move(kept));
		return;
	}
	if (threads > 1) {
		kept->Partition(top_n.GetLayout().GetOffsets()[top_n.group_types.size()], radix_bits);
	}
	Add(std::move(kept));
}

void GroupTopNGlobalSinkState::KeepRunsLeft(ClientContext &context, const GroupTopNTable &top_n) {
	std::deque<SharedRun> left;
	{
		const absl::MutexLock guard {lock};
		left.swap(shared_runs);
	}
	irs::ParallelFor(context, left.size(), [&](const idx_t place) {
		const absl::MutexLock guard {left[place].lock};
		if (left[place].run) {
			Keep(context, top_n, *left[place].run);
			left[place].run.reset();
		}
	});
}

class GroupTopNLocalSinkState : public LocalSinkState {
public:
	explicit GroupTopNLocalSinkState(const GroupTopNTable &top_n) {
		group_chunk.InitializeEmpty(top_n.group_types);
	}

	irs::GroupsInBound &Groups(ClientContext &context, GroupTopNGlobalSinkState &gstate) {
		return groups ? *groups : groups.emplace(BufferAllocator::Get(context), gstate.bound);
	}
	SharedRun &Join(ClientContext &context, const GroupTopNTable &top_n, GroupTopNGlobalSinkState &gstate);
	void Leave(ClientContext &context, const GroupTopNTable &top_n, GroupTopNGlobalSinkState &gstate, idx_t places);

	DataChunk group_chunk;
	std::optional<irs::GroupsInBound> groups;
	idx_t thread = DConstants::INVALID_INDEX;
	idx_t known_bytes = 0;
	idx_t known_places = 0;
	idx_t place = 0;
	optional_ptr<SharedRun> shared;
};

SharedRun &GroupTopNLocalSinkState::Join(ClientContext &context, const GroupTopNTable &top_n,
                                         GroupTopNGlobalSinkState &gstate) {
	const auto bytes = gstate.largest_run.load(std::memory_order_relaxed);
	if (shared && bytes == known_bytes) {
		return *shared;
	}
	known_bytes = bytes;
	const auto places = gstate.PlacesFor(bytes);
	if (shared && places == known_places) {
		return *shared;
	}
	known_places = places;
	Leave(context, top_n, gstate, places);
	if (thread == DConstants::INVALID_INDEX) {
		thread = gstate.AddThread();
	}
	place = gstate.PlaceOf(thread, places);
	shared = gstate.SharedRunAt(place);
	const absl::MutexLock guard {shared->lock};
	shared->thread_count++;
	return *shared;
}

void GroupTopNLocalSinkState::Leave(ClientContext &context, const GroupTopNTable &top_n,
                                    GroupTopNGlobalSinkState &gstate, const idx_t places) {
	if (!shared) {
		return;
	}
	std::unique_ptr<GroupTopNRun> run;
	{
		const absl::MutexLock guard {shared->lock};
		if (--shared->thread_count == 0 && place >= places) {
			run = std::move(shared->run);
		}
	}
	shared = nullptr;
	if (run) {
		gstate.Keep(context, top_n, *run);
	}
}

class GroupTopNGlobalSourceState : public GlobalSourceState {
public:
	explicit GroupTopNGlobalSourceState(const GroupTopNTable &top_n)
	    : column_ids(GroupedAggregateHashTable::GroupColumns(top_n.GetLayout())) {
	}

	const std::vector<column_t> column_ids;
	std::atomic<idx_t> next_part {0};
	std::atomic<idx_t> done_rows {0};
};

class GroupTopNLocalSourceState : public LocalSourceState {
public:
	GroupTopNLocalSourceState(ExecutionContext &context, const GroupTopNTable &top_n)
	    : aggregate_allocator(BufferAllocator::Get(context.client)), row_state(aggregate_allocator) {
		scan_chunk.Initialize(BufferAllocator::Get(context.client), top_n.ScanChunkTypes());
		cast_vectors.resize(top_n.group_types.size());
	}

	ArenaAllocator aggregate_allocator;
	RowOperationsState row_state;
	DataChunk scan_chunk;
	std::vector<std::unique_ptr<Vector>> cast_vectors;
	std::optional<GroupMerger> merger;
	std::span<data_ptr_t> rows;
};

} // namespace

GroupTopNTable::GroupTopNTable(GroupingSet &grouping_set_p, const GroupedAggregateData &op_p,
                               TupleDataValidityType group_validity_p, bool is_sorted_p, idx_t offset_p)
    : GroupingSetTable(grouping_set_p, op_p, group_validity_p), is_sorted(is_sorted_p), offset(offset_p) {
}

bool GroupTopNTable::Fits(ClientContext &context, const GroupedAggregateData &data, const TupleDataLayout &layout) {
	static constexpr idx_t MEMORY_DIVISOR = 4;
	static constexpr idx_t NARROW_ROW_BYTES = 32;
	const auto thread_memory = BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() /
	                           (MEMORY_DIVISOR * TaskScheduler::QueryThreads(context));
	const auto limit = data.group_limit.limit.GetIndex();
	const auto most_groups = GroupedAggregateData::MAXIMUM_UNPARTITIONED_GROUPS *
	                         std::max<idx_t>(layout.GetRowWidth(), NARROW_ROW_BYTES) / NARROW_ROW_BYTES;
	if (limit <= STANDARD_VECTOR_SIZE) {
		return true;
	}
	return limit <= thread_memory / MemoryPerGroup(data, layout) && (limit <= most_groups || Sorts(context, limit));
}

bool GroupTopNTable::Sorts(ClientContext &context, const idx_t limit) {
	static constexpr idx_t MAXIMUM_THREADS = 2;
	return limit <= STANDARD_VECTOR_SIZE || TaskScheduler::QueryThreads(context) <= MAXIMUM_THREADS;
}

void GroupTopNTable::AddParams(InsertionOrderPreservingMap<std::string> &result) const {
	auto &group_limit = op.group_limit;
	if (!is_sorted) {
		result["Group Limit"] = absl::StrCat(group_limit.limit.GetIndex());
		return;
	}
	std::vector<PhysicalTopN::OrderParam> order_params;
	order_params.reserve(group_limit.columns.size());
	for (idx_t i = 0; i < group_limit.columns.size(); i++) {
		order_params.emplace_back(op.groups[group_limit.columns[i]]->ToString(), group_limit.order[i].order_type);
	}
	PhysicalTopN::TopNParamsToString(result, group_limit.limit.GetIndex() - offset, offset, order_params);
}

std::unique_ptr<GlobalSinkState> GroupTopNTable::GetGlobalSinkState(ClientContext &context) const {
	return std::make_unique<GroupTopNGlobalSinkState>(context, *this);
}

std::unique_ptr<LocalSinkState> GroupTopNTable::GetLocalSinkState(ExecutionContext &) const {
	return std::make_unique<GroupTopNLocalSinkState>(*this);
}

void GroupTopNTable::ResetGlobalSinkState(ClientContext &context, GlobalSinkState &gstate, idx_t thread_count) const {
	gstate.Cast<GroupTopNGlobalSinkState>().Clear(context, *this, thread_count);
}

void GroupTopNTable::ResetLocalSinkState(ExecutionContext &, GlobalSinkState &, LocalSinkState &lstate_p) const {
	auto &lstate = lstate_p.Cast<GroupTopNLocalSinkState>();
	lstate.group_chunk.Reset();
	lstate.groups.reset();
	lstate.thread = DConstants::INVALID_INDEX;
	lstate.shared = nullptr;
}

SinkResultType GroupTopNTable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                                    DataChunk &payload_input, const std::vector<idx_t> &filter) const {
	auto &gstate = input.global_state.Cast<GroupTopNGlobalSinkState>();
	auto &lstate = input.local_state.Cast<GroupTopNLocalSinkState>();
	PopulateGroupChunk(lstate.group_chunk, chunk);
	auto &groups = lstate.Groups(context.client, gstate);
	if (groups.Select(lstate.group_chunk, payload_input) == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &shared = lstate.Join(context.client, *this, gstate);
	const absl::MutexLock guard {shared.lock};
	auto run = shared.run ? std::move(shared.run)
	                      : std::make_unique<GroupTopNRun>(context.client, *this, gstate.bound);
	run->Sink(groups, filter);
	gstate.NoteRun(run->SharableBytes());
	shared.run = std::move(run);
	return SinkResultType::NEED_MORE_INPUT;
}

void GroupTopNTable::Combine(ExecutionContext &context, GlobalSinkState &gstate_p, LocalSinkState &lstate_p) const {
	lstate_p.Cast<GroupTopNLocalSinkState>().Leave(context.client, *this, gstate_p.Cast<GroupTopNGlobalSinkState>(), 0);
}

void GroupTopNTable::Finalize(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	gstate.KeepRunsLeft(context, *this);
	gstate.bound.known_groups.Reset();
	gstate.Split(context, GetLayout().GetOffsets()[group_types.size()]);
	if (is_sorted) {
		gstate.Sort(context, *this);
	}
	if (gstate.temporary_memory_state) {
		gstate.temporary_memory_state->SetZero();
	}
}

std::unique_ptr<GlobalSourceState> GroupTopNTable::GetGlobalSourceState(ClientContext &) const {
	return std::make_unique<GroupTopNGlobalSourceState>(*this);
}

std::unique_ptr<LocalSourceState> GroupTopNTable::GetLocalSourceState(ExecutionContext &context) const {
	return std::make_unique<GroupTopNLocalSourceState>(context, *this);
}

void GroupTopNTable::ResetGlobalSourceState(ClientContext &, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSourceState>();
	gstate.next_part = 0;
	gstate.done_rows = 0;
}

void GroupTopNTable::ResetLocalSourceState(ExecutionContext &, LocalSourceState &lstate_p) const {
	auto &lstate = lstate_p.Cast<GroupTopNLocalSourceState>();
	lstate.aggregate_allocator.Reset();
	lstate.row_state.addresses.reset();
	lstate.scan_chunk.Reset();
	lstate.merger.reset();
	lstate.rows = {};
}

SourceResultType GroupTopNTable::GetData(ExecutionContext &context, DataChunk &chunk, GlobalSinkState &sink_p,
                                         OperatorSourceInput &input) const {
	auto &sink = sink_p.Cast<GroupTopNGlobalSinkState>();
	auto &gstate = input.global_state.Cast<GroupTopNGlobalSourceState>();
	auto &lstate = input.local_state.Cast<GroupTopNLocalSourceState>();
	idx_t done_rows = 0;
	while (lstate.rows.empty()) {
		const auto part = gstate.next_part.fetch_add(1, std::memory_order_relaxed);
		if (part >= sink.parts.size()) {
			return SourceResultType::FINISHED;
		}
		if (!sink.parts[part].is_merged) {
			if (!lstate.merger) {
				lstate.merger.emplace(context.client, *this, sink);
			}
			done_rows += lstate.merger->MergePart(part);
		}
		lstate.rows = sink.parts[part].rows;
	}
	const auto count = std::min<idx_t>(lstate.rows.size(), STANDARD_VECTOR_SIZE);
	Vector locations(LogicalType::POINTER, data_ptr_cast(lstate.rows.data()), count);
	lstate.rows = lstate.rows.subspan(count);
	gstate.done_rows.fetch_add(done_rows + count, std::memory_order_relaxed);

	const auto &all = *FlatVector::IncrementalSelectionVector();
	auto &scan_chunk = lstate.scan_chunk;
	scan_chunk.Reset();
	sink.runs[0]->Groups().Gather(locations, all, count, gstate.column_ids, scan_chunk, all, lstate.cast_vectors);
	scan_chunk.SetChildCardinality(count);
	RowOperations::FinalizeStates(lstate.row_state, GetLayout(), locations, scan_chunk, group_types.size());
	PopulateOutput(scan_chunk, chunk);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

void GroupTopNTable::Release(GlobalSinkState &sink) const {
	sink.Cast<GroupTopNGlobalSinkState>().Release();
}

ProgressData GroupTopNTable::GetProgress(ClientContext &, GlobalSinkState &sink, GlobalSourceState &gstate) const {
	const auto rows = sink.Cast<GroupTopNGlobalSinkState>().row_count;
	const auto done = gstate.Cast<GroupTopNGlobalSourceState>().done_rows.load(std::memory_order_relaxed);
	return ProgressData {double(done), double(std::max<idx_t>(rows, 1)), false};
}

idx_t GroupTopNTable::MaxThreads(GlobalSinkState &sink) const {
	return sink.Cast<GroupTopNGlobalSinkState>().parts.size();
}

} // namespace duckdb
