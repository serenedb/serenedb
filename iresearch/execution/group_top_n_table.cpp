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
#include "iresearch/utils/cpu_groups.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/distinct_estimate.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/utils/relax.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <mutex>
#include <numeric>
#include <optional>
#include <span>
#include <utility>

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

idx_t MostCopiesOfGroups(const GroupedAggregateData &data, const idx_t threads) {
	return data.KeepsValues() ? threads : std::min<idx_t>(threads, irs::CpuGroups::OfProcess().Count());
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
	GroupTopNRun(ClientContext &context, const GroupTopNTable &top_n, irs::GroupBound &bound, idx_t parts = 1);

	template <typename GROUPS>
	void Sink(GROUPS &groups, const std::vector<idx_t> &filter, idx_t rows_in_bound);
	idx_t SharableBytes() const;
	std::unique_ptr<KeptGroups> Finish();

private:
	std::unique_ptr<GroupedAggregateHashTable> CreateTable() const;
	void EstimateGroups();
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
	const double most_groups;
	idx_t lookups = 0;
	irs::DistinctSeen seen;
	irs::DistinctSeen seen_before;
	idx_t expected_groups = 0;
	bool groups_return = false;
};

GroupTopNRun::GroupTopNRun(ClientContext &context_p, const GroupTopNTable &top_n_p, irs::GroupBound &bound_p,
                           const idx_t parts)
    : context(context_p), top_n(top_n_p), bound(bound_p),
      bounded(BufferAllocator::Get(context), bound_p, TaskScheduler::QueryThreads(context)), table(CreateTable()),
      most_groups(static_cast<double>(bound.limit) / static_cast<double>(parts)) {
}

std::unique_ptr<GroupedAggregateHashTable> GroupTopNRun::CreateTable() const {
	static constexpr idx_t DEAD_GROUP_FACTOR = 2;
	const auto groups = DEAD_GROUP_FACTOR * (std::min<idx_t>(bound.limit, STANDARD_VECTOR_SIZE) + STANDARD_VECTOR_SIZE);
	return top_n.CreateHT(context, GroupedAggregateHashTable::GetCapacityForCount(groups), 0);
}

template <typename GROUPS>
void GroupTopNRun::Sink(GROUPS &groups, const std::vector<idx_t> &filter, const idx_t rows_in_bound) {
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
	seen.draws += static_cast<double>(groups.CountOfRuns());
	seen.distinct += static_cast<double>(bounded.AddTo(*table, groups, filter, rows_in_bound));
	if (seen.draws >= std::max<double>(2 * seen_before.draws, STANDARD_VECTOR_SIZE)) {
		EstimateGroups();
	}
}

void GroupTopNRun::EstimateGroups() {
	static constexpr double MOST_LIMITS = 16;
	static constexpr double LEAST_PART_SEEN = 0.25;
	static constexpr double LEAST_GROUPS_PER_KEPT = 1.1;
	const auto most = std::max(MOST_LIMITS * most_groups, 2 * seen.distinct);
	const auto groups = irs::RareValues(seen_before, seen, most);
	seen_before = seen;
	groups_return = groups < most;
	expected_groups = LossyNumericCast<idx_t>(std::min(most_groups, groups));
	bounded.KeepAllGroups(*table, seen.distinct >= LEAST_PART_SEEN * most_groups &&
	                                  groups <= LEAST_GROUPS_PER_KEPT * most_groups);
}

idx_t GroupTopNRun::SharableBytes() const {
	const auto &layout = table->GetLayout();
	if (!groups_return || HoldsStatesApart(layout, *table->GetAggregateAllocator())) {
		return 0;
	}
	const auto capacity =
	    std::max(table->Capacity(), GroupedAggregateHashTable::GetCapacityForCount(expected_groups));
	const auto slots = std::min(capacity * sizeof(ht_entry_t), expected_groups * ABSL_CACHELINE_SIZE);
	return slots + expected_groups * layout.GetRowWidth();
}

void GroupTopNRun::Grow() {
	static constexpr idx_t MOST_GROWTH = 4;
	const auto wanted = GroupedAggregateHashTable::GetCapacityForCount(expected_groups + STANDARD_VECTOR_SIZE);
	const auto most = groups_return ? wanted : std::min(wanted, MOST_GROWTH * table->Capacity());
	table->Resize(std::max(most, 2 * table->Capacity()));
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
	      cpus(irs::CpuGroups::OfProcess()), shared_runs(cpus.Count() * MostParts(cpus)) {
		if (bound.limit > STANDARD_VECTOR_SIZE) {
			temporary_memory_state = TemporaryMemoryManager::Get(context).Register(context);
			Reserve(context, top_n);
		}
	}

	void Reserve(ClientContext &context, const GroupTopNTable &top_n);
	void Clear(ClientContext &context, const GroupTopNTable &top_n, idx_t thread_count);
	void Release();
	void ShareRunsOf(idx_t bytes);
	bool SharesRuns() const {
		return shares_runs.load(std::memory_order_relaxed);
	}
	void SinkShared(ClientContext &context, const GroupTopNTable &top_n, irs::GroupsInBound &groups,
	                const std::vector<idx_t> &filter) ABSL_NO_THREAD_SAFETY_ANALYSIS;
	void KeepSharedRuns(ClientContext &context, const GroupTopNTable &top_n);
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

private:
	static idx_t RadixBitsFor(const idx_t threads) {
		static constexpr idx_t PARTITIONS_PER_THREAD = 4;
		return std::clamp<idx_t>(std::bit_width(PARTITIONS_PER_THREAD * threads - 1), 4, 10);
	}

	static idx_t MostParts(const irs::CpuGroups &cpus) {
		static constexpr idx_t PARTS_PER_CORE = 2;
		return std::bit_ceil(PARTS_PER_CORE * cpus.Cores());
	}

	const irs::CpuGroups &cpus;
	std::vector<SharedRun> shared_runs;
	std::atomic<bool> shares_runs {false};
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
	bool CutsMany(const TupleDataCollection &groups, const std::vector<data_ptr_t> &rows);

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

bool GroupMerger::CutsMany(const TupleDataCollection &groups, const std::vector<data_ptr_t> &rows) {
	static constexpr idx_t SAMPLED_ROWS = 64;
	std::vector<data_ptr_t> sample;
	const auto step = rows.size() / SAMPLED_ROWS + 1;
	sample.reserve(rows.size() / step + 1);
	for (idx_t i = 0; i < rows.size(); i += step) {
		sample.push_back(rows[i]);
	}
	return !sample.empty() && filter.KeptPart(groups, std::move(sample)) < 0.75;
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
	const auto cuts_first = sink.may_exceed_bound && (run_count == 1 || CutsMany(groups, merged));
	if (cuts_first) {
		Cut(groups, merged);
	}
	if (run_count > 1) {
		Merge(groups, merged, 2 * sink.bound.limit / sink.parts.size());
	}
	if (sink.may_exceed_bound && !cuts_first) {
		Cut(groups, merged);
	}
	sink.parts[part].is_merged = true;
	return row_count - merged.size();
}

void GroupTopNGlobalSinkState::Reserve(ClientContext &context, const GroupTopNTable &top_n) {
	if (temporary_memory_state) {
		const auto most_groups = MostCopiesOfGroups(top_n.op, threads) * bound.limit;
		temporary_memory_state->SetRemainingSizeAndUpdateReservation(
		    context, most_groups * MemoryPerGroup(top_n.op, top_n.GetLayout()));
	}
}

void GroupTopNGlobalSinkState::Release() {
	for (auto &shared : shared_runs) {
		const absl::MutexLock guard {shared.lock};
		shared.run.reset();
	}
	const absl::MutexLock guard {lock};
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
	shares_runs.store(false, std::memory_order_relaxed);
	threads = thread_count;
	radix_bits = RadixBitsFor(threads);
	bound.Reset();
	Reserve(context, top_n);
}

void GroupTopNGlobalSinkState::ShareRunsOf(const idx_t bytes) {
	static constexpr double MOST_PART_OF_CACHES = 0.4;
	const auto caches = static_cast<double>(cpus.Count() * cpus.CacheBytes());
	if (threads > 1 && static_cast<double>(threads * bytes) > MOST_PART_OF_CACHES * caches) {
		shares_runs.store(true, std::memory_order_relaxed);
	}
}

void GroupTopNGlobalSinkState::SinkShared(ClientContext &context, const GroupTopNTable &top_n,
                                          irs::GroupsInBound &groups, const std::vector<idx_t> &filter) {
	static constexpr idx_t MOST_IDLE_ROUNDS = 1024;
	static constexpr idx_t PARTS_PER_THREAD = 2;
	const auto seat = cpus.CurrentSeat();
	const auto bits = std::bit_width(PARTS_PER_THREAD * std::min(threads, cpus.Cores()) - 1);
	const auto parts = idx_t(1) << bits;
	const auto runs = std::span(shared_runs).subspan(seat.group * MostParts(cpus), parts);
	const auto first = seat.seat * parts / seat.seats;
	groups.SplitByHash(bits);

	std::array<idx_t, irs::GroupsInBound::kMostParts> left;
	idx_t left_count = 0;
	for (idx_t i = 0; i < parts; i++) {
		left[left_count] = (first + i) % parts;
		left_count += groups.HasPart(left[left_count]);
	}
	const auto sinks = [&](const idx_t part, const bool waits) ABSL_NO_THREAD_SAFETY_ANALYSIS {
		auto &shared = runs[part];
		std::unique_lock guard {shared.lock, std::defer_lock};
		if (waits) {
			guard.lock();
		} else if (!guard.try_lock()) {
			return false;
		}
		auto run = shared.run ? std::move(shared.run) : std::make_unique<GroupTopNRun>(context, top_n, bound, parts);
		run->Sink(groups.TakePart(part), filter, groups.Count());
		shared.run = std::move(run);
		return true;
	};
	for (idx_t idle_rounds = 0; left_count != 0; idle_rounds++) {
		idx_t still_left = 0;
		for (const auto part : std::span(left).first(left_count)) {
			left[still_left] = part;
			still_left += !sinks(part, idle_rounds == MOST_IDLE_ROUNDS);
		}
		if (still_left != left_count) {
			left_count = still_left;
			idle_rounds = 0;
		}
		irs::Relax();
	}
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

void GroupTopNGlobalSinkState::KeepSharedRuns(ClientContext &context, const GroupTopNTable &top_n) {
	std::vector<std::unique_ptr<GroupTopNRun>> left;
	for (auto &shared : shared_runs) {
		const absl::MutexLock guard {shared.lock};
		if (shared.run) {
			left.push_back(std::move(shared.run));
		}
	}
	irs::ParallelFor(context, left.size(), [&](const idx_t i) { Keep(context, top_n, *left[i]); });
}

class GroupTopNLocalSinkState : public LocalSinkState {
public:
	explicit GroupTopNLocalSinkState(const GroupTopNTable &top_n) {
		group_chunk.InitializeEmpty(top_n.group_types);
	}

	irs::GroupsInBound &Groups(ClientContext &context, GroupTopNGlobalSinkState &gstate) {
		return groups ? *groups : groups.emplace(BufferAllocator::Get(context), gstate.bound);
	}
	void SinkShared(ClientContext &context, const GroupTopNTable &top_n, GroupTopNGlobalSinkState &gstate,
	                const DataChunk &payload, const std::vector<idx_t> &filter);
	void SinkCollected(ClientContext &context, const GroupTopNTable &top_n, GroupTopNGlobalSinkState &gstate);
	void DropCollected() {
		collected_groups.Reset();
		collected_payload.Reset();
	}

	DataChunk group_chunk;
	std::optional<irs::GroupsInBound> groups;
	std::unique_ptr<GroupTopNRun> run;

private:
	DataChunk collected_groups;
	DataChunk collected_payload;
	optional_ptr<const std::vector<idx_t>> collected_filter;
};

void GroupTopNLocalSinkState::SinkShared(ClientContext &context, const GroupTopNTable &top_n,
                                         GroupTopNGlobalSinkState &gstate, const DataChunk &payload,
                                         const std::vector<idx_t> &filter) {
	static constexpr idx_t LEAST_ROWS = STANDARD_VECTOR_SIZE / 2;
	if (groups->Count() >= LEAST_ROWS) {
		gstate.SinkShared(context, top_n, *groups, filter);
		return;
	}
	if (collected_groups.ColumnCount() == 0) {
		collected_groups.Initialize(BufferAllocator::Get(context), top_n.group_types);
		collected_payload.Initialize(BufferAllocator::Get(context), payload.GetTypes());
		collected_filter = filter;
	}
	groups->AppendTo(collected_groups, collected_payload);
	if (collected_groups.size() >= LEAST_ROWS) {
		SinkCollected(context, top_n, gstate);
	}
}

void GroupTopNLocalSinkState::SinkCollected(ClientContext &context, const GroupTopNTable &top_n,
                                            GroupTopNGlobalSinkState &gstate) {
	if (collected_groups.size() == 0) {
		return;
	}
	if (groups->Select(collected_groups, collected_payload) != 0) {
		gstate.SinkShared(context, top_n, *groups, *collected_filter);
	}
	DropCollected();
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

static bool RunsOnFewThreads(ClientContext &context) {
	static constexpr idx_t FEW_THREADS = 2;
	return TaskScheduler::QueryThreads(context) <= FEW_THREADS;
}

bool GroupTopNTable::Fits(ClientContext &context, const GroupedAggregateData &data, const TupleDataLayout &layout) {
	static constexpr idx_t MEMORY_DIVISOR = 4;
	static constexpr idx_t NARROW_ROW_BYTES = 32;
	static constexpr idx_t CACHE_PER_GROUP = 40;
	static constexpr idx_t CACHE_PER_GROUP_OF_FEW_THREADS = 100;
	const auto threads = TaskScheduler::QueryThreads(context);
	const auto &cpus = irs::CpuGroups::OfProcess();
	const auto cache_per_group =
	    threads < cpus.Count() * cpus.Cores() ? CACHE_PER_GROUP_OF_FEW_THREADS : CACHE_PER_GROUP;
	const auto copies = MostCopiesOfGroups(data, threads);
	const auto memory_of_copy =
	    BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() / (MEMORY_DIVISOR * copies);
	const auto limit = data.group_limit.limit.GetIndex();
	const auto keys_in_order = data.group_limit.keys_in_order;
	const auto unpartitioned = GroupedAggregateData::MostUnpartitionedGroups(context, keys_in_order);
	const auto most_narrow_groups =
	    keys_in_order ? unpartitioned : std::min<idx_t>(unpartitioned, cpus.CacheBytes() / cache_per_group);
	const auto most_groups = std::min(
	    unpartitioned, most_narrow_groups * std::max<idx_t>(layout.GetRowWidth(), NARROW_ROW_BYTES) / NARROW_ROW_BYTES);
	if (limit <= STANDARD_VECTOR_SIZE) {
		return true;
	}
	const auto fits_any_limit = (data.group_limit.needs_order || keys_in_order) && RunsOnFewThreads(context);
	return limit <= memory_of_copy / MemoryPerGroup(data, layout) && (limit <= most_groups || fits_any_limit);
}

bool GroupTopNTable::Sorts(ClientContext &context, const GroupLimit &group_limit) {
	return group_limit.needs_order &&
	       (group_limit.limit.GetIndex() <= STANDARD_VECTOR_SIZE || RunsOnFewThreads(context));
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
	lstate.run.reset();
	lstate.DropCollected();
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
	if (gstate.SharesRuns()) {
		lstate.SinkShared(context.client, *this, gstate, payload_input, filter);
		return SinkResultType::NEED_MORE_INPUT;
	}
	if (!lstate.run) {
		lstate.run = std::make_unique<GroupTopNRun>(context.client, *this, gstate.bound);
	}
	lstate.run->Sink(groups, filter, groups.Count());
	gstate.ShareRunsOf(lstate.run->SharableBytes());
	return SinkResultType::NEED_MORE_INPUT;
}

void GroupTopNTable::Combine(ExecutionContext &context, GlobalSinkState &gstate_p, LocalSinkState &lstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	auto &lstate = lstate_p.Cast<GroupTopNLocalSinkState>();
	lstate.SinkCollected(context.client, *this, gstate);
	if (lstate.run) {
		gstate.Keep(context.client, *this, *lstate.run);
		lstate.run.reset();
	}
}

void GroupTopNTable::Finalize(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	gstate.KeepSharedRuns(context, *this);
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
