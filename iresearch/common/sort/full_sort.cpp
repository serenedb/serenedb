#include "iresearch/common/sorting/full_sort.hpp"
#include "iresearch/common/sorting/hash_partition_table.hpp"
#include "iresearch/common/sorting/row_order_check.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/types/column/column_data_allocator.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <string>
#include <string_view>

namespace duckdb {

struct FullSortRun {
	const LocalSinkState *owner;
	std::unique_ptr<ColumnDataCollection> rows;
	std::string first;
	std::string last;
	idx_t batch;
	idx_t ordinal;
	bool is_cut_later = false;

	bool IsEarlier(const FullSortRun &other) const {
		return batch != other.batch ? batch < other.batch : ordinal < other.ordinal;
	}
	bool HasManyKeys() const {
		return is_cut_later || first < last;
	}
};

struct FullSortRunOrder {
	bool operator()(const std::unique_ptr<FullSortRun> &lhs, const std::unique_ptr<FullSortRun> &rhs) const {
		if (const auto order = lhs->first.compare(rhs->first)) {
			return order < 0;
		}
		if (lhs->HasManyKeys() != rhs->HasManyKeys()) {
			return rhs->HasManyKeys();
		}
		return lhs->IsEarlier(*rhs);
	}
};

using FullSortRuns = std::multiset<std::unique_ptr<FullSortRun>, FullSortRunOrder>;

//===--------------------------------------------------------------------===//
// FullSortGlobalSinkState
//===--------------------------------------------------------------------===//
class FullSortGlobalSinkState : public GlobalSinkState {
public:
	FullSortGlobalSinkState(ClientContext &client, const FullSort &full_sort);

	// OVER(PARTITION BY...) (hash grouping)
	ProgressData GetSinkProgress(const ProgressData source_progress);

	bool CanPrecede(const FullSortRun &lhs, const FullSortRun &rhs) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	FullSortRuns::iterator AddRun(std::unique_ptr<FullSortRun> run);
	FullSortRuns::iterator InsertRun(std::unique_ptr<FullSortRun> run) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
	void ExtendRunFront(FullSortRuns::iterator run, std::string first);
	void ExtendRunBack(FullSortRuns::iterator run, const std::string &last);
	void CutRun(FullSortRuns::iterator run, std::string last);
	void MakeSortTasks();
	GlobalSourceState &GetSortSource(InterruptState &interrupt);

	//! System and query state
	ClientContext &client;
	const FullSort &full_sort;
	mutable absl::Mutex lock;

	// OVER(...) (sorting)
	const std::unique_ptr<GlobalSinkState> sort_global;
	std::unique_ptr<GlobalSourceState> sort_source;

	struct SortTask {
		const ColumnDataCollection *rows;
		idx_t begin;
		idx_t end;
	};

	enum class PartitionOrder : uint8_t { UNKNOWN, KEPT, FLIPPED };

	std::atomic<bool> ordered;
	std::atomic<PartitionOrder> partition_order {PartitionOrder::UNKNOWN};
	FullSortRuns runs;
	std::unique_ptr<ColumnDataCollection> collected;
	std::vector<std::unique_ptr<FullSortRun>> unsorted;
	std::vector<SortTask> sort_tasks;
	std::atomic<idx_t> next_sort_task {0};

	// Threading
	std::atomic<idx_t> count {0};
	//! Keeps the sink progress monotonic
	MonotonicProgress sink_progress;
};

FullSortGlobalSinkState::FullSortGlobalSinkState(ClientContext &client, const FullSort &full_sort)
    : client(client), full_sort(full_sort), sort_global(full_sort.sort->GetGlobalSinkState(client)),
      ordered(full_sort.may_be_ordered) {
}

bool FullSortGlobalSinkState::CanPrecede(const FullSortRun &lhs, const FullSortRun &rhs) const {
	if (lhs.is_cut_later || rhs.is_cut_later) {
		return true;
	}
	if (full_sort.HasOrder() || lhs.IsEarlier(rhs)) {
		return lhs.last <= rhs.first;
	}
	return lhs.last < rhs.first;
}

FullSortRuns::iterator FullSortGlobalSinkState::AddRun(std::unique_ptr<FullSortRun> run) {
	absl::MutexLock guard(lock);
	return InsertRun(std::move(run));
}

void FullSortGlobalSinkState::CutRun(const FullSortRuns::iterator run, std::string last) {
	absl::MutexLock guard(lock);
	const auto next = std::next(run);
	auto cut = std::move(runs.extract(run).value());
	if (next != runs.begin() && next != runs.end() && !CanPrecede(**std::prev(next), **next)) {
		ordered = false;
	}
	cut->last = std::move(last);
	cut->is_cut_later = false;
	InsertRun(std::move(cut));
}

FullSortRuns::iterator FullSortGlobalSinkState::InsertRun(std::unique_ptr<FullSortRun> run) {
	const auto added = runs.insert(std::move(run));
	const auto next = std::next(added);
	if ((added != runs.begin() && !CanPrecede(**std::prev(added), **added)) ||
	    (next != runs.end() && !CanPrecede(**added, **next))) {
		ordered = false;
	}
	return added;
}

void FullSortGlobalSinkState::ExtendRunFront(const FullSortRuns::iterator run, std::string first) {
	absl::MutexLock guard(lock);
	std::swap((*run)->first, first);
	if (run != runs.begin() && !CanPrecede(**std::prev(run), **run)) {
		std::swap((*run)->first, first);
		ordered = false;
	}
}

void FullSortGlobalSinkState::ExtendRunBack(const FullSortRuns::iterator run, const std::string &last) {
	absl::MutexLock guard(lock);
	(*run)->last = last;
	const auto next = std::next(run);
	if (next != runs.end() && !CanPrecede(**run, **next)) {
		ordered = false;
	}
}

void FullSortGlobalSinkState::MakeSortTasks() {
	static constexpr idx_t TASK_ROWS = 16 * STANDARD_VECTOR_SIZE;
	for (const auto &run : unsorted) {
		const auto rows = run->rows->Count();
		for (idx_t begin = 0; begin < rows; begin += TASK_ROWS) {
			sort_tasks.push_back({run->rows.get(), begin, MinValue(begin + TASK_ROWS, rows)});
		}
	}
}

GlobalSourceState &FullSortGlobalSinkState::GetSortSource(InterruptState &interrupt) {
	absl::MutexLock guard(lock);
	if (!sort_source) {
		sort_tasks.clear();
		unsorted.clear();
		OperatorSinkFinalizeInput finalize {*sort_global, interrupt};
		full_sort.sort->Finalize(client, finalize);
		sort_source = full_sort.sort->GetGlobalSourceState(client, *sort_global);
	}
	return *sort_source;
}

ProgressData FullSortGlobalSinkState::GetSinkProgress(const ProgressData source) {
	absl::MutexLock guard(lock);
	if (ordered) {
		return sink_progress.Update(source);
	}
	return Sort::GetSinkProgress(source, full_sort.sort->GetSortedCount(*sort_global), count, sink_progress);
}

SinkFinalizeType FullSort::Finalize(ClientContext &client, OperatorSinkFinalizeInput &finalize) const {
	auto &gsink = finalize.global_state.Cast<FullSortGlobalSinkState>();

	//	Did we get any data?
	if (!gsink.count) {
		return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
	}

	//	OVER(ORDER BY...)
	while (!gsink.runs.empty()) {
		auto run = std::move(gsink.runs.extract(gsink.runs.begin()).value());
		if (!gsink.ordered) {
			gsink.unsorted.push_back(std::move(run));
		} else if (gsink.collected) {
			gsink.collected->Combine(*run->rows);
		} else {
			gsink.collected = std::move(run->rows);
		}
	}
	gsink.MakeSortTasks();

	return SinkFinalizeType::READY;
}

void FullSort::SortColumnData(ExecutionContext &context, hash_t hash_bin, OperatorSinkFinalizeInput &finalize) const {
	auto &gsink = finalize.global_state.Cast<FullSortGlobalSinkState>();
	auto &sort_global = *gsink.sort_global;
	std::unique_ptr<LocalSinkState> sort_local;
	DataChunk rows;
	while (true) {
		const idx_t next = gsink.next_sort_task++;
		if (next >= gsink.sort_tasks.size()) {
			break;
		}
		const auto &task = gsink.sort_tasks[next];
		if (!sort_local) {
			sort_local = sort->GetLocalSinkState(context, sort_global);
			task.rows->InitializeScanChunk(rows);
		}
		OperatorSinkInput sink {sort_global, *sort_local, finalize.interrupt_state};
		ColumnDataScanState scan;
		task.rows->InitializeScan(scan);
		task.rows->Seek(task.begin, scan, rows);
		bool has_rows = true;
		if (scan.current_row_index < task.begin) {
			has_rows = task.rows->Scan(scan, rows);
		}
		for (; has_rows && scan.current_row_index < task.end; has_rows = task.rows->Scan(scan, rows)) {
			sort->Sink(context, rows, sink);
		}
	}
	if (sort_local) {
		OperatorSinkCombineInput combine {sort_global, *sort_local, finalize.interrupt_state};
		sort->Combine(context, combine);
	}
}

ProgressData FullSort::GetSinkProgress(ClientContext &client, GlobalSinkState &gstate,
                                       const ProgressData source) const {
	return gstate.Cast<FullSortGlobalSinkState>().GetSinkProgress(source);
}

//===--------------------------------------------------------------------===//
// FullSortRunCollector
//===--------------------------------------------------------------------===//
class FullSortRunCollector {
public:
	FullSortRunCollector(ClientContext &client, const FullSort &full_sort, const LocalSinkState &owner, idx_t batch);

	bool Collect(FullSortGlobalSinkState &gstate, DataChunk &rows);
	void FinishRuns(FullSortGlobalSinkState &gstate);
	void StartBatch(const idx_t index) {
		batch = index;
	}
	idx_t CollectedSize() const {
		return allocator->AllocationSize();
	}

private:
	using PartitionOrder = FullSortGlobalSinkState::PartitionOrder;

	static constexpr idx_t MIN_RUNS = 16;
	static constexpr idx_t CHUNKS_PER_RUN = 8;
	static constexpr idx_t CHUNKS_PER_PUBLISH = 8;
	static constexpr idx_t MAX_PIECES = 64;
	static constexpr idx_t MAX_PARTITIONS = 128;
	static constexpr idx_t MIN_PARTITION_ROWS = 1024;
	static constexpr idx_t MIN_FLIP_ROWS = 1024;

	struct OpenRun {
		std::optional<FullSortRuns::iterator> run;
		ColumnDataAppendState append;
		std::vector<std::unique_ptr<ColumnDataCollection>> backward_pieces;
		std::string first;
		std::string last;
		idx_t unpublished_chunks = 0;
		idx_t last_key_row = 0;
		bool is_cut_later = false;
	};

	struct OpenPartition {
		OpenRun run;
		DataChunk buffer;
	};

	struct Boundary {
		std::string_view first;
		std::string_view last;
	};

	static std::vector<LogicalType> KeyTypes(const FullSort &full_sort);
	static std::vector<OrderModifiers> KeyModifiers(const FullSort &full_sort);

	void ChooseOrders(FullSortGlobalSinkState &gstate, const DataChunk &rows);
	Boundary BoundaryOf(const DataChunk &rows);
	std::unique_ptr<ColumnDataCollection> NewCollection() const {
		return std::make_unique<ColumnDataCollection>(allocator, full_sort.payload_types);
	}
	bool TryExtendRun(FullSortGlobalSinkState &gstate, OpenRun &open, DataChunk &rows);
	void ExtendRun(FullSortGlobalSinkState &gstate, OpenRun &open, DataChunk &rows);
	void ExtendCutRuns(FullSortGlobalSinkState &gstate, DataChunk &rows, const Boundary &boundary);
	void AppendRows(FullSortGlobalSinkState &gstate, OpenRun &open, DataChunk &rows, const Boundary &boundary,
	                bool is_cut_later);
	void CutLastKey(FullSortGlobalSinkState &gstate, OpenRun &open);
	void ExtendRunBackwards(FullSortGlobalSinkState &gstate, OpenRun &open, const DataChunk &rows);
	void PublishRun(FullSortGlobalSinkState &gstate, OpenRun &open);
	void FinishRun(FullSortGlobalSinkState &gstate, OpenRun &open);
	bool CollectPartitions(FullSortGlobalSinkState &gstate, const DataChunk &rows);
	void AddToPartition(FullSortGlobalSinkState &gstate, OpenPartition &partition, const DataChunk &rows,
	                    std::span<sel_t> added);
	void FlushPartition(FullSortGlobalSinkState &gstate, OpenPartition &partition);
	void ForgetPartitions() {
		partitions.clear();
		partition_table.Clear();
		partitioned_rows = 0;
	}

	ClientContext &client;
	const FullSort &full_sort;
	const LocalSinkState &owner;
	std::shared_ptr<ColumnDataAllocator> allocator;
	OpenRun open_run;
	std::vector<std::unique_ptr<OpenPartition>> partitions;
	HashPartitionTable partition_table;
	idx_t partitioned_rows = 0;
	SelectionVector partition_rows {STANDARD_VECTOR_SIZE};
	Vector partition_hashes {LogicalType::HASH};
	SelectionVector backwards {STANDARD_VECTOR_SIZE};
	idx_t batch;
	idx_t run_count = 0;
	idx_t cut_count = 0;
	idx_t chunk_count = 0;
	DataChunk run_rows;
	DataChunk cut_rows;
	std::vector<OrderModifiers> key_modifiers;
	SelectionVector boundary_sel {2};
	DataChunk boundary_rows;
	DataChunk boundary_keys;
	RowOrderCheck order_check;
	bool has_order = false;
	bool flips_partitions = false;
};

FullSortRunCollector::FullSortRunCollector(ClientContext &client, const FullSort &full_sort,
                                           const LocalSinkState &owner, const idx_t batch)
    : client(client), full_sort(full_sort), owner(owner),
      allocator(std::make_shared<ColumnDataAllocator>(client, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR,
                                                      ColumnDataCollectionLifetime::REGULAR)),
      batch(batch), key_modifiers(KeyModifiers(full_sort)),
      order_check(KeyTypes(full_sort), key_modifiers, full_sort.sort_ids, full_sort.partition_key_count) {
	run_rows.InitializeEmpty(full_sort.payload_types);
	cut_rows.InitializeEmpty(full_sort.payload_types);
	boundary_sel.set_index(0, 0);
	boundary_rows.InitializeEmpty(KeyTypes(full_sort));
	boundary_keys.Initialize(client, {LogicalType::BLOB});
}

std::vector<LogicalType> FullSortRunCollector::KeyTypes(const FullSort &full_sort) {
	std::vector<LogicalType> types;
	types.reserve(full_sort.orders.size());
	for (const auto &order : full_sort.orders) {
		types.push_back(order.expression->GetReturnType());
	}
	return types;
}

std::vector<OrderModifiers> FullSortRunCollector::KeyModifiers(const FullSort &full_sort) {
	std::vector<OrderModifiers> modifiers;
	modifiers.reserve(full_sort.orders.size());
	for (const auto &order : full_sort.orders) {
		modifiers.emplace_back(order.type, order.null_order);
	}
	return modifiers;
}

void FullSortRunCollector::ChooseOrders(FullSortGlobalSinkState &gstate, const DataChunk &rows) {
	auto chosen = gstate.partition_order.load();
	if (chosen == PartitionOrder::UNKNOWN) {
		auto wanted = PartitionOrder::KEPT;
		if (full_sort.partition_key_count && rows.size() >= MIN_FLIP_ROWS) {
			order_check.Compare(rows);
			const auto flipped = order_check.Rows(true);
			if (order_check.Rows(false).down && (!flipped.down || !flipped.up)) {
				wanted = PartitionOrder::FLIPPED;
			}
		}
		if (gstate.partition_order.compare_exchange_strong(chosen, wanted)) {
			chosen = wanted;
		}
	}
	has_order = true;
	flips_partitions = chosen == PartitionOrder::FLIPPED;
	if (!flips_partitions) {
		return;
	}
	for (auto &modifiers : std::span(key_modifiers).first(full_sort.partition_key_count)) {
		modifiers.order_type =
		    modifiers.order_type == OrderType::ASCENDING ? OrderType::DESCENDING : OrderType::ASCENDING;
		modifiers.null_type = modifiers.null_type == OrderByNullType::NULLS_FIRST ? OrderByNullType::NULLS_LAST
		                                                                          : OrderByNullType::NULLS_FIRST;
	}
}

bool FullSortRunCollector::TryExtendRun(FullSortGlobalSinkState &gstate, OpenRun &open, DataChunk &rows) {
	order_check.Compare(rows);
	const auto steps = order_check.Rows(flips_partitions);
	if (!steps.up && (steps.down || !open.backward_pieces.empty())) {
		ExtendRunBackwards(gstate, open, rows);
		return true;
	}
	if (!steps.down) {
		ExtendRun(gstate, open, rows);
		return true;
	}
	return false;
}

bool FullSortRunCollector::Collect(FullSortGlobalSinkState &gstate, DataChunk &rows) {
	if (!has_order) {
		ChooseOrders(gstate, rows);
	}
	if (!partitions.empty()) {
		return CollectPartitions(gstate, rows);
	}
	if (run_count - cut_count <= MIN_RUNS + chunk_count / CHUNKS_PER_RUN) {
		++chunk_count;
		if (TryExtendRun(gstate, open_run, rows)) {
			return true;
		}
		if (order_check.Rows(flips_partitions).down == 1) {
			const auto break_begin = order_check.BreakBegin(flips_partitions);
			run_rows.Slice(rows, 0, break_begin);
			ExtendRun(gstate, open_run, run_rows);
			run_rows.Slice(rows, break_begin, rows.size());
			ExtendRun(gstate, open_run, run_rows);
			return true;
		}
	}
	return full_sort.partition_key_count && CollectPartitions(gstate, rows);
}

bool FullSortRunCollector::CollectPartitions(FullSortGlobalSinkState &gstate, const DataChunk &rows) {
	const auto count = rows.size();
	const auto is_first = partitions.empty();
	VectorOperations::Hash(rows.data[full_sort.sort_ids[0]], partition_hashes, count);
	for (idx_t i = 1; i < full_sort.partition_key_count; ++i) {
		VectorOperations::CombineHash(partition_hashes, rows.data[full_sort.sort_ids[i]], count);
	}
	UnifiedVectorFormat hashes;
	partition_hashes.ToUnifiedFormat(hashes);
	const auto hash_data = UnifiedVectorFormat::GetData<hash_t>(hashes);
	std::array<uint8_t, STANDARD_VECTOR_SIZE> row_partitions;
	std::array<uint16_t, MAX_PARTITIONS> partition_ends {};
	for (idx_t row = 0; row < count; ++row) {
		const auto partition = partition_table.Find(hash_data[hashes.sel->get_index(row)]);
		if (partition == MAX_PARTITIONS) {
			if (is_first) {
				ForgetPartitions();
				return false;
			}
			if (partitioned_rows < MAX_PARTITIONS * MIN_PARTITION_ROWS) {
				return false;
			}
			FinishRuns(gstate);
			ForgetPartitions();
			return CollectPartitions(gstate, rows);
		}
		row_partitions[row] = static_cast<uint8_t>(partition);
		++partition_ends[partition];
	}
	const auto ends = std::span(partition_ends).first(partition_table.partitions.size());
	absl::c_partial_sum(ends, ends.begin());
	for (auto row = count; row-- > 0;) {
		partition_rows.set_index(--ends[row_partitions[row]], row);
	}

	partitions.reserve(ends.size());
	while (partitions.size() < ends.size()) {
		partitions.push_back(std::make_unique<OpenPartition>());
	}
	for (idx_t i = 0; i < ends.size(); ++i) {
		const idx_t begin = ends[i];
		const idx_t end = i + 1 < ends.size() ? ends[i + 1] : count;
		AddToPartition(gstate, *partitions[i], rows, {partition_rows.data() + begin, end - begin});
	}
	if (is_first) {
		if (!absl::c_all_of(partitions, [&](const auto &partition) {
			    order_check.Compare(partition->buffer);
			    const auto steps = order_check.Rows(flips_partitions);
			    return !steps.down || !steps.up;
		    })) {
			ForgetPartitions();
			return false;
		}
		FinishRun(gstate, open_run);
	}
	partitioned_rows += count;
	return true;
}

void FullSortRunCollector::AddToPartition(FullSortGlobalSinkState &gstate, OpenPartition &partition,
                                          const DataChunk &rows, std::span<sel_t> added) {
	auto &buffer = partition.buffer;
	if (!buffer.ColumnCount()) {
		buffer.Initialize(client, full_sort.payload_types);
	}
	while (!added.empty()) {
		const auto count = MinValue<idx_t>(added.size(), STANDARD_VECTOR_SIZE - buffer.size());
		buffer.Append(rows, SelectionVector(added.data(), count), count);
		added = added.subspan(count);
		if (buffer.size() == STANDARD_VECTOR_SIZE) {
			FlushPartition(gstate, partition);
		}
	}
}

void FullSortRunCollector::FlushPartition(FullSortGlobalSinkState &gstate, OpenPartition &partition) {
	if (!partition.buffer.size()) {
		return;
	}
	if (!TryExtendRun(gstate, partition.run, partition.buffer)) {
		gstate.ordered = false;
		ExtendRun(gstate, partition.run, partition.buffer);
	}
	partition.buffer.Reset();
}

void FullSortRunCollector::FinishRuns(FullSortGlobalSinkState &gstate) {
	FinishRun(gstate, open_run);
	for (const auto &partition : partitions) {
		FlushPartition(gstate, *partition);
		FinishRun(gstate, partition->run);
	}
}

void FullSortRunCollector::PublishRun(FullSortGlobalSinkState &gstate, OpenRun &open) {
	if (open.backward_pieces.empty()) {
		gstate.ExtendRunBack(*open.run, open.last);
	} else {
		gstate.ExtendRunFront(*open.run, open.first);
	}
	open.unpublished_chunks = 0;
}

void FullSortRunCollector::FinishRun(FullSortGlobalSinkState &gstate, OpenRun &open) {
	if (open.is_cut_later) {
		CutLastKey(gstate, open);
	} else if (open.unpublished_chunks) {
		PublishRun(gstate, open);
	}
	for (auto &piece : open.backward_pieces | std::views::reverse) {
		(**open.run)->rows->Combine(*piece);
	}
	open.backward_pieces.clear();
	open.run.reset();
	open.unpublished_chunks = 0;
	open.is_cut_later = false;
}

void FullSortRunCollector::CutLastKey(FullSortGlobalSinkState &gstate, OpenRun &open) {
	auto &rows = *(**open.run)->rows;
	DataChunk chunk;
	rows.InitializeScanChunk(chunk);
	ColumnDataScanState scan;
	rows.InitializeScan(scan);
	rows.Seek(open.last_key_row, scan, chunk);
	idx_t kept_rows = 0;
	std::string kept_last;
	while (true) {
		kept_rows = scan.current_row_index;
		const auto boundary = BoundaryOf(chunk);
		if (boundary.last >= open.last) {
			break;
		}
		kept_last = boundary.last;
		rows.Scan(scan, chunk);
	}
	order_check.Compare(chunk);
	const auto begin = order_check.LastKeyBegin();
	if (kept_rows + begin == 0) {
		gstate.CutRun(*open.run, open.last);
		return;
	}

	auto last_rows = NewCollection();
	ColumnDataAppendState append;
	last_rows->InitializeAppend(append);
	cut_rows.Slice(chunk, begin, chunk.size());
	last_rows->Append(append, cut_rows);
	if (begin) {
		cut_rows.Slice(chunk, 0, begin);
		kept_last = BoundaryOf(cut_rows).last;
	} else if (kept_last.empty()) {
		DataChunk before;
		rows.InitializeScanChunk(before);
		ColumnDataScanState scan_before;
		rows.InitializeScan(scan_before);
		rows.Seek(kept_rows - 1, scan_before, before);
		kept_last = BoundaryOf(before).last;
	}
	DataChunk head;
	head.Initialize(client, full_sort.payload_types);
	if (begin) {
		head.Append(cut_rows);
	}
	while (rows.Scan(scan, chunk)) {
		last_rows->Append(append, chunk);
	}
	rows.Truncate(kept_rows);
	if (begin) {
		rows.Append(head);
	}
	gstate.CutRun(*open.run, std::move(kept_last));
	gstate.AddRun(std::make_unique<FullSortRun>(&owner, std::move(last_rows), open.last, open.last, batch, run_count));
	++run_count;
	++cut_count;
}

FullSortRunCollector::Boundary FullSortRunCollector::BoundaryOf(const DataChunk &rows) {
	boundary_sel.set_index(1, rows.size() - 1);
	boundary_rows.Reset();
	for (idx_t i = 0; i < boundary_rows.ColumnCount(); ++i) {
		boundary_rows.data[i].Slice(rows.data[full_sort.sort_ids[i]], boundary_sel, 2);
	}
	boundary_rows.SetChildCardinality(2);
	boundary_keys.Reset();
	CreateSortKeyHelpers::CreateSortKey(boundary_rows, key_modifiers, boundary_keys.data[0]);
	const auto keys = FlatVector::GetData<string_t>(boundary_keys.data[0]);
	return {keys[0].AsView(), keys[1].AsView()};
}

void FullSortRunCollector::ExtendRun(FullSortGlobalSinkState &gstate, OpenRun &open, DataChunk &rows) {
	auto boundary = BoundaryOf(rows);
	if (open.run && (!open.backward_pieces.empty() || open.last > boundary.first)) {
		FinishRun(gstate, open);
		boundary = BoundaryOf(rows);
	}
	if (&open == &open_run && !full_sort.HasOrder()) {
		ExtendCutRuns(gstate, rows, boundary);
	} else {
		AppendRows(gstate, open, rows, boundary, false);
	}
}

void FullSortRunCollector::ExtendCutRuns(FullSortGlobalSinkState &gstate, DataChunk &rows, const Boundary &boundary) {
	if (open_run.is_cut_later) {
		AppendRows(gstate, open_run, rows, boundary, true);
		return;
	}
	idx_t end = 0;
	if (!open_run.run || open_run.last >= boundary.first) {
		if (boundary.first < boundary.last) {
			order_check.Compare(rows);
			end = order_check.FirstKeyEnd();
		} else {
			end = rows.size();
		}
		if (end == rows.size()) {
			AppendRows(gstate, open_run, rows, boundary, false);
			return;
		}
		cut_rows.Slice(rows, 0, end);
		AppendRows(gstate, open_run, cut_rows, BoundaryOf(cut_rows), false);
	}
	FinishRun(gstate, open_run);
	cut_rows.Slice(rows, end, rows.size());
	AppendRows(gstate, open_run, cut_rows, BoundaryOf(cut_rows), true);
	++cut_count;
}

void FullSortRunCollector::AppendRows(FullSortGlobalSinkState &gstate, OpenRun &open, DataChunk &rows,
                                      const Boundary &boundary, const bool is_cut_later) {
	if (open.run && open.last < boundary.last) {
		open.last_key_row = (**open.run)->rows->Count();
	}
	open.last = boundary.last;
	if (!open.run) {
		auto collection = NewCollection();
		open.append = ColumnDataAppendState();
		collection->InitializeAppend(open.append);
		open.run = gstate.AddRun(std::make_unique<FullSortRun>(
		    &owner, std::move(collection), std::string(boundary.first), open.last, batch, run_count, is_cut_later));
		open.is_cut_later = is_cut_later;
		open.last_key_row = 0;
		++run_count;
	} else if (++open.unpublished_chunks == CHUNKS_PER_PUBLISH) {
		PublishRun(gstate, open);
	}
	(**open.run)->rows->Append(open.append, rows);
}

void FullSortRunCollector::ExtendRunBackwards(FullSortGlobalSinkState &gstate, OpenRun &open, const DataChunk &rows) {
	idx_t added = 0;
	for (idx_t begin = rows.size(), end = begin; begin-- > 0;) {
		if (begin && order_check.IsPeer(begin)) {
			continue;
		}
		for (auto row = begin; row < end; ++row) {
			backwards.set_index(added++, row);
		}
		end = begin;
	}
	run_rows.Slice(rows, backwards, rows.size());
	auto boundary = BoundaryOf(run_rows);
	if (open.run && (open.backward_pieces.empty() || open.backward_pieces.size() == MAX_PIECES ||
	                 boundary.last > open.first || (!full_sort.HasOrder() && boundary.last == open.first))) {
		FinishRun(gstate, open);
		boundary = BoundaryOf(run_rows);
	}
	open.first = boundary.first;
	if (!open.run) {
		open.run = gstate.AddRun(std::make_unique<FullSortRun>(&owner, NewCollection(), open.first,
		                                                       std::string(boundary.last), batch, run_count));
		++run_count;
	} else if (++open.unpublished_chunks == CHUNKS_PER_PUBLISH) {
		PublishRun(gstate, open);
	}
	open.backward_pieces.emplace_back(NewCollection())->Append(run_rows);
}

//===--------------------------------------------------------------------===//
// FullSortLocalSinkState
//===--------------------------------------------------------------------===//
// Formerly PartitionLocalSinkState
class FullSortLocalSinkState : public LocalSinkState {
public:
	FullSortLocalSinkState(ClientContext &client, const FullSort &full_sort)
	    : client(client), full_sort(full_sort), payload(client, full_sort.payload_types, full_sort.sort_exprs) {
	}

	bool Collect(FullSortGlobalSinkState &gstate) {
		if (!collector) {
			collector = std::make_unique<FullSortRunCollector>(client, full_sort, *this, batch);
		}
		return collector->Collect(gstate, payload.Rows());
	}
	void FinishRuns(FullSortGlobalSinkState &gstate) {
		if (collector) {
			collector->FinishRuns(gstate);
		}
	}
	void StartBatch(const idx_t index) {
		batch = index;
		if (collector) {
			collector->StartBatch(index);
		}
	}

	ClientContext &client;
	const FullSort &full_sort;
	SortPayload payload;
	std::unique_ptr<FullSortRunCollector> collector;

	// OVER(ORDER BY...) (only sorting)
	std::unique_ptr<LocalSinkState> sort_local;

private:
	idx_t batch = 0;
};

SinkNextBatchType FullSort::NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &batch) const {
	auto &gstate = batch.global_state.Cast<FullSortGlobalSinkState>();
	auto &lstate = batch.local_state.Cast<FullSortLocalSinkState>();
	lstate.FinishRuns(gstate);
	if (lstate.partition_info.batch_index.IsValid()) {
		lstate.StartBatch(lstate.partition_info.batch_index.GetIndex());
	}
	return SinkNextBatchType::READY;
}

bool FullSort::IsOrdered(const GlobalSinkState &gstate) const {
	return gstate.Cast<FullSortGlobalSinkState>().ordered;
}

idx_t FullSort::GetCollectedSize(const LocalSinkState &lstate) const {
	const auto &collector = lstate.Cast<FullSortLocalSinkState>().collector;
	return collector ? collector->CollectedSize() : 0;
}

std::vector<FullSort::Run> FullSort::TakeRuns(GlobalSinkState &sink, optional_ptr<LocalSinkState> owner) const {
	auto &gstate = sink.Cast<FullSortGlobalSinkState>();
	if (owner) {
		owner->Cast<FullSortLocalSinkState>().FinishRuns(gstate);
	}

	std::vector<Run> taken;
	{
		absl::MutexLock guard(gstate.lock);
		std::erase_if(gstate.runs, [&](const std::unique_ptr<FullSortRun> &run) {
			if (owner && run->owner != owner.get()) {
				return false;
			}
			taken.emplace_back(run->batch, run->ordinal, std::move(run->rows));
			return true;
		});
	}
	absl::c_sort(taken, [](const Run &lhs, const Run &rhs) {
		return lhs.batch != rhs.batch ? lhs.batch < rhs.batch : lhs.ordinal < rhs.ordinal;
	});
	return taken;
}

DataChunk &FullSort::ComputePayload(DataChunk &input_chunk, LocalSinkState &lstate) const {
	return lstate.Cast<FullSortLocalSinkState>().payload.Compute(input_chunk);
}

bool FullSort::TryCollect(OperatorSinkInput &sink) const {
	auto &gstate = sink.global_state.Cast<FullSortGlobalSinkState>();
	auto &lstate = sink.local_state.Cast<FullSortLocalSinkState>();
	if (!gstate.ordered) {
		return false;
	}
	if (!lstate.Collect(gstate)) {
		gstate.ordered = false;
		return false;
	}
	gstate.count += lstate.payload.Rows().size();
	return true;
}

SinkResultType FullSort::Sink(ExecutionContext &context, DataChunk &input_chunk, OperatorSinkInput &sink) const {
	auto &payload = ComputePayload(input_chunk, sink.local_state);
	if (TryCollect(sink)) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &gstate = sink.global_state.Cast<FullSortGlobalSinkState>();
	auto &lstate = sink.local_state.Cast<FullSortLocalSinkState>();
	lstate.FinishRuns(gstate);

	//	OVER(ORDER BY...)
	gstate.count += input_chunk.size();

	auto &sort_local = lstate.sort_local;
	if (!sort_local) {
		sort_local = sort->GetLocalSinkState(context, *gstate.sort_global);
	}
	OperatorSinkInput input {*gstate.sort_global, *sort_local, sink.interrupt_state};
	sort->Sink(context, payload, input);

	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType FullSort::Combine(ExecutionContext &context, OperatorSinkCombineInput &combine) const {
	auto &gstate = combine.global_state.Cast<FullSortGlobalSinkState>();
	auto &lstate = combine.local_state.Cast<FullSortLocalSinkState>();

	//	OVER(ORDER BY...)
	lstate.FinishRuns(gstate);
	if (!lstate.sort_local) {
		return SinkCombineResultType::FINISHED;
	}
	OperatorSinkCombineInput input {*gstate.sort_global, *lstate.sort_local, combine.interrupt_state};
	sort->Combine(context, input);
	lstate.sort_local.reset();
	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// FullSortGlobalSourceState
//===--------------------------------------------------------------------===//
class FullSortGlobalSourceState : public GlobalSourceState {
public:
	explicit FullSortGlobalSourceState(FullSortGlobalSinkState &gsink);

	FullSortGlobalSinkState &gsink;
	FullSort::ChunkRows chunk_rows;
};

FullSortGlobalSourceState::FullSortGlobalSourceState(FullSortGlobalSinkState &gsink) : gsink(gsink) {
	if (!gsink.count) {
		return;
	}

	//	One sorted group
	FullSort::ChunkRow chunk_row;
	chunk_row.count = gsink.count;
	chunk_row.chunks = gsink.collected ? gsink.collected->ChunkCount()
	                                   : (chunk_row.count + STANDARD_VECTOR_SIZE - 1) / STANDARD_VECTOR_SIZE;
	chunk_rows.emplace_back(chunk_row);
}

//===--------------------------------------------------------------------===//
// FullSort
//===--------------------------------------------------------------------===//
FullSort::FullSort(ClientContext &client, const std::vector<BoundOrderByNode> &order_bys, const Types &input_types,
                   bool may_be_ordered, idx_t partition_key_count)
    : SortStrategy(input_types), may_be_ordered(may_be_ordered), partition_key_count(partition_key_count) {
	orders.reserve(order_bys.size());
	for (const auto &order : order_bys) {
		orders.emplace_back(order.Copy());
	}
	AddSortColumns(orders);

	sort = CreateSort(client, orders, false);
}

std::unique_ptr<GlobalSinkState> FullSort::GetGlobalSinkState(ClientContext &client) const {
	return std::make_unique<FullSortGlobalSinkState>(client, *this);
}

std::unique_ptr<LocalSinkState> FullSort::GetLocalSinkState(ExecutionContext &context) const {
	return std::make_unique<FullSortLocalSinkState>(context.client, *this);
}

std::unique_ptr<GlobalSourceState> FullSort::GetGlobalSourceState(ClientContext &client, GlobalSinkState &sink) const {
	return std::make_unique<FullSortGlobalSourceState>(sink.Cast<FullSortGlobalSinkState>());
}

const FullSort::ChunkRows &FullSort::GetHashGroups(GlobalSourceState &gstate) const {
	auto &gsource = gstate.Cast<FullSortGlobalSourceState>();
	return gsource.chunk_rows;
}

SourceResultType FullSort::MaterializeColumnData(ExecutionContext &context, idx_t hash_bin,
                                                 OperatorSourceInput &source) const {
	auto &gsink = source.global_state.Cast<FullSortGlobalSourceState>().gsink;
	if (gsink.ordered) {
		return SourceResultType::FINISHED;
	}
	auto &sort_global = gsink.GetSortSource(source.interrupt_state);
	auto sort_local = sort->GetLocalSourceState(context, sort_global);
	OperatorSourceInput input {sort_global, *sort_local, source.interrupt_state};
	return sort->MaterializeColumnData(context, input);
}

FullSort::HashGroupPtr FullSort::GetColumnData(idx_t hash_bin, OperatorSourceInput &source) const {
	auto &gsink = source.global_state.Cast<FullSortGlobalSourceState>().gsink;

	D_ASSERT(hash_bin == 0);
	if (gsink.ordered) {
		return std::move(gsink.collected);
	}

	OperatorSourceInput input {*gsink.sort_source, source.local_state, source.interrupt_state};
	auto result = sort->GetColumnData(input);
	gsink.sort_source.reset();

	//	Just because MaterializeColumnData returned FINISHED doesn't mean that the same thread will
	//	get the result...
	if (result && result->Count() == gsink.count) {
		return result;
	}

	return nullptr;
}

SortStrategy::SortedGroup FullSort::GetSortedGroup(idx_t hash_bin, GlobalSinkState &gstate) const {
	D_ASSERT(hash_bin == 0);
	return {*sort, *gstate.Cast<FullSortGlobalSinkState>().sort_global, partition_key_count};
}

} // namespace duckdb
