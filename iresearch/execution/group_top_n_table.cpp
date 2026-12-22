#include "iresearch/execution/group_top_n_table.hpp"

#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/partitioned_tuple_data.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/group_limits.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/execution/top_n_rows.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"

#include <algorithm>
#include <atomic>

namespace duckdb {

namespace {

constexpr idx_t DEAD_GROUP_FACTOR = 2;
constexpr idx_t COMPACTION_FACTOR = 2;

idx_t RunCapacity(idx_t groups) {
	return GroupedAggregateHashTable::GetCapacityForCount(DEAD_GROUP_FACTOR * (groups + STANDARD_VECTOR_SIZE));
}

class GroupTopNGlobalSinkState;

class GroupTopNRun {
public:
	GroupTopNRun(ClientContext &context, const GroupTopNTable &top_n, GroupTopNGlobalSinkState &gstate);

	void Sink(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter);
	void Cut() {
		top.Cut();
	}
	bool IsBetterBaseThan(const GroupTopNRun &other) const {
		return top.IsBetterBaseThan(other.top);
	}
	void Merge(GroupTopNRun &other);
	void Sort() {
		rows = irs::SortedPointers(keyed_rows, top);
	}

	idx_t Count() const {
		return rows.size();
	}
	void Scan(idx_t offset, Vector &locations, const std::vector<column_t> &column_ids, DataChunk &result,
	          std::vector<std::unique_ptr<Vector>> &cast_vectors) const;

private:
	idx_t AddSample(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter, idx_t count, idx_t size);
	void Add(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter, const SelectionVector &added,
	         idx_t count);
	void AddNewGroups(idx_t created);
	void DropDeadGroups();
	void CollectRows();
	data_ptr_t *Pointers() {
		return FlatVector::GetDataMutable<data_ptr_t>(top.Rows().data[keyed_rows.Output()[0]]);
	}
	std::unique_ptr<GroupedAggregateHashTable> CreateTable(idx_t capacity) const;

	ClientContext &context;
	const GroupTopNTable &top_n;
	const irs::GroupBound &bound;
	const irs::KeyedRows &keyed_rows;
	const idx_t maximum_capacity;

	irs::GroupBoundFilter bound_filter;
	SelectionVector sel {STANDARD_VECTOR_SIZE};
	SelectionVector sample_sel {STANDARD_VECTOR_SIZE};
	SelectionVector rest_sel {STANDARD_VECTOR_SIZE};
	DataChunk rest;

	std::unique_ptr<GroupedAggregateHashTable> table;
	irs::SelectedGroups selected;
	DataChunk new_groups;
	Vector new_rows {LogicalType::POINTER};
	DataChunk new_keys;
	irs::TopNRows top;
	std::vector<data_ptr_t> rows;
};

class GroupTopNGlobalSinkState : public GlobalSinkState {
public:
	GroupTopNGlobalSinkState(ClientContext &context_p, const GroupTopNTable &top_n)
	    : context(context_p), temporary_memory_state(TemporaryMemoryManager::Get(context).Register(context)),
	      bound(top_n.group_types, top_n.op.group_limit),
	      keyed_rows(irs::PointersByKeys(bound.keys.OrderTypes(), bound.keys.OrderModifiers())),
	      row_width(top_n.GetLayout().GetRowWidth()) {
		Reserve(TaskScheduler::QueryThreads(context));
	}

	idx_t RunGroups() const {
		return MinValue<idx_t>(bound.limit, BufferManager::GetBufferManager(context).GetMaxMemory() / row_width);
	}
	void Reserve(idx_t threads) {
		const auto groups = RunGroups();
		temporary_memory_state->SetMinimumReservation(
		    threads * RunMemory(RunCapacity(MinValue<idx_t>(groups, STANDARD_VECTOR_SIZE))));
		temporary_memory_state->SetRemainingSizeAndUpdateReservation(context, threads * RunMemory(RunCapacity(groups)));
	}

	ClientContext &context;
	std::unique_ptr<TemporaryMemoryState> temporary_memory_state;
	irs::GroupBound bound;
	const irs::KeyedRows keyed_rows;
	const idx_t row_width;
	irs::PairwiseMerge<GroupTopNRun> merge;
	std::unique_ptr<GroupTopNRun> output;

private:
	idx_t RunMemory(idx_t capacity) const {
		const auto rows = COMPACTION_FACTOR * capacity + GroupedAggregateHashTable::ResizeThreshold(capacity);
		return rows * row_width + capacity * sizeof(ht_entry_t);
	}
};

GroupTopNRun::GroupTopNRun(ClientContext &context_p, const GroupTopNTable &top_n_p, GroupTopNGlobalSinkState &gstate)
    : context(context_p), top_n(top_n_p), bound(gstate.bound), keyed_rows(gstate.keyed_rows),
      maximum_capacity(RunCapacity(gstate.RunGroups())), bound_filter(BufferAllocator::Get(context), bound),
      top(BufferAllocator::Get(context), keyed_rows, bound.limit, gstate.bound.boundary) {
	rest.InitializeEmpty(top_n.group_types);
	new_groups.InitializeEmpty(top_n.group_types);
	auto key_types = bound.keys.OrderTypes();
	key_types.push_back(LogicalType::POINTER);
	new_keys.InitializeEmpty(key_types);
}

std::unique_ptr<GroupedAggregateHashTable> GroupTopNRun::CreateTable(idx_t capacity) const {
	auto result = top_n.CreateHT(context, capacity, 0);
	result->RecordNewGroupRows();
	return result;
}

void GroupTopNRun::Sink(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter) {
	static constexpr idx_t SAMPLES_PER_GROUP = 4;
	static constexpr idx_t SMALLEST_SAMPLE = 64;
	static constexpr idx_t SMALLEST_REST = 3;
	const auto sample =
	    MaxValue(SAMPLES_PER_GROUP * MinValue<idx_t>(bound.limit, STANDARD_VECTOR_SIZE), SMALLEST_SAMPLE);
	auto count = bound_filter.Select(groups, sel);
	if (count >= (1 + SMALLEST_REST) * sample) {
		count = AddSample(groups, payload, filter, count, sample);
	}
	Add(groups, payload, filter, sel, count);
}

idx_t GroupTopNRun::AddSample(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter,
                              const idx_t count, const idx_t size) {
	const auto step = count / size;
	const auto is_whole = count == groups.size();
	idx_t sampled = 0;
	idx_t left = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto row = is_whole ? i : sel.get_index(i);
		const auto is_sampled = i % step == 0;
		sample_sel.set_index(sampled, row);
		rest_sel.set_index(left, row);
		sampled += is_sampled;
		left += !is_sampled;
	}
	Add(groups, payload, filter, sample_sel, sampled);
	rest.Slice(groups, rest_sel, left);
	const auto kept = bound_filter.Select(rest, sel);
	for (idx_t i = 0; i < kept; i++) {
		sel.set_index(i, rest_sel.get_index(kept == left ? i : sel.get_index(i)));
	}
	return kept;
}

void GroupTopNRun::Add(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter,
                       const SelectionVector &added, const idx_t count) {
	if (count == 0) {
		return;
	}
	if (!table) {
		table = CreateTable(RunCapacity(MinValue<idx_t>(bound.limit, STANDARD_VECTOR_SIZE)));
	}
	AddNewGroups(selected.AddTo(*table, groups, payload, filter, added, count));
}

void GroupTopNRun::AddNewGroups(const idx_t created) {
	if (created == 0) {
		return;
	}
	table->SliceNewGroups(new_groups, created);
	for (idx_t i = 0; i < bound.columns.size(); i++) {
		new_keys.data[i].Reference(new_groups.data[bound.columns[i]]);
	}
	std::copy_n(table->NewGroupRows(), created, FlatVector::GetDataMutable<data_ptr_t>(new_rows));
	FlatVector::SetSize(new_rows, created);
	new_keys.data.back().Reference(new_rows);
	top.Add(new_keys, new_keys);
	if (table->Capacity() >= maximum_capacity && table->Count() + STANDARD_VECTOR_SIZE > table->ResizeThreshold()) {
		DropDeadGroups();
	}
}

void GroupTopNRun::CollectRows() {
	rows.clear();
	rows.reserve(top.Size());
	const auto pointers = Pointers();
	top.VisitRows([&](const idx_t row) { rows.push_back(pointers[row]); });
}

void GroupTopNRun::DropDeadGroups() {
	top.Cut();
	CollectRows();
	if (table->GetMaterializedCount() < COMPACTION_FACTOR * table->Capacity()) {
		table->KeepRows(rows.data(), rows.size());
		return;
	}
	if (table->GetAggregateAllocator()->SizeInBytes() == 0) {
		TupleDataChunkState moved;
		table->CompactRows(moved, rows.data(), rows.size());
	} else {
		auto copy = CreateTable(table->Capacity());
		copy->CopyRows(*table, rows.data(), rows.size());
		table = std::move(copy);
	}
	const auto pointers = Pointers();
	auto moved = rows.begin();
	top.VisitRows([&](const idx_t row) { pointers[row] = *moved++; });
}

void GroupTopNRun::Merge(GroupTopNRun &other) {
	if (other.top.Size() == 0) {
		return;
	}
	other.CollectRows();
	DataChunk groups;
	groups.Initialize(BufferAllocator::Get(context), top_n.group_types);
	AggregateHTLookupState lookup_state;
	Vector targets(LogicalType::POINTER);
	SelectionVector created_sel(STANDARD_VECTOR_SIZE);
	for (idx_t begin = 0; begin < other.rows.size(); begin += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, other.rows.size() - begin);
		Vector sources(LogicalType::POINTER, data_ptr_cast(other.rows.data() + begin), count);
		other.table->GatherGroups(lookup_state, sources, *FlatVector::IncrementalSelectionVector(), count, groups);
		const auto kept = bound_filter.Select(groups, sel);
		if (kept == 0) {
			continue;
		}
		if (kept != count) {
			groups.Slice(sel, kept);
			sources.Slice(sel, kept);
			sources.Flatten();
		}
		const auto created = table->FindOrCreateGroups(groups, targets, created_sel);
		RowOperationsState row_state(*table->GetAggregateAllocator());
		RowOperations::CombineStates(row_state, *table->GetLayoutPtr(), sources, targets);
		AddNewGroups(created);
	}
	table->AdoptAllocators(*other.table);
	top.Cut();
}

void GroupTopNRun::Scan(const idx_t offset, Vector &locations, const std::vector<column_t> &column_ids,
                        DataChunk &result, std::vector<std::unique_ptr<Vector>> &cast_vectors) const {
	const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, rows.size() - offset);
	std::copy_n(rows.data() + offset, count, FlatVector::GetDataMutable<data_ptr_t>(locations));
	FlatVector::SetSize(locations, count);
	table->GetPartitionedData().GetPartitions()[0]->Gather(locations, *FlatVector::IncrementalSelectionVector(), count,
	                                                       column_ids, result,
	                                                       *FlatVector::IncrementalSelectionVector(), cast_vectors);
	result.SetChildCardinality(count);
}

class GroupTopNLocalSinkState : public LocalSinkState {
public:
	explicit GroupTopNLocalSinkState(const GroupTopNTable &top_n) {
		group_chunk.InitializeEmpty(top_n.group_types);
	}

	DataChunk group_chunk;
	std::unique_ptr<GroupTopNRun> run;
};

class GroupTopNGlobalSourceState : public GlobalSourceState {
public:
	explicit GroupTopNGlobalSourceState(const GroupTopNTable &top_n)
	    : column_ids(GroupedAggregateHashTable::GroupColumns(top_n.GetLayout())), next(top_n.Offset()) {
	}

	const std::vector<column_t> column_ids;
	std::atomic<idx_t> next;
};

class GroupTopNLocalSourceState : public LocalSourceState {
public:
	GroupTopNLocalSourceState(ExecutionContext &context, const GroupTopNTable &top_n)
	    : aggregate_allocator(BufferAllocator::Get(context.client)), row_state(aggregate_allocator),
	      rows(LogicalType::POINTER) {
		scan_chunk.Initialize(BufferAllocator::Get(context.client), top_n.ScanChunkTypes());
		cast_vectors.resize(top_n.group_types.size());
	}

	ArenaAllocator aggregate_allocator;
	RowOperationsState row_state;
	DataChunk scan_chunk;
	Vector rows;
	std::vector<std::unique_ptr<Vector>> cast_vectors;
};

} // namespace

GroupTopNTable::GroupTopNTable(GroupingSet &grouping_set_p, const GroupedAggregateData &op_p,
                               TupleDataValidityType group_validity_p, idx_t offset_p)
    : GroupingSetTable(grouping_set_p, op_p, group_validity_p), offset(offset_p) {
}

void GroupTopNTable::AddParams(InsertionOrderPreservingMap<std::string> &result) const {
	auto &group_limit = op.group_limit;
	std::vector<PhysicalTopN::OrderParam> order_params;
	order_params.reserve(group_limit.columns.size());
	for (idx_t i = 0; i < group_limit.columns.size(); i++) {
		order_params.emplace_back(op.groups[group_limit.columns[i]]->ToString(), group_limit.order[i].order_type);
	}
	PhysicalTopN::TopNParamsToString(result, group_limit.limit.GetIndex() - offset, offset, order_params);
}

std::unique_ptr<GlobalSinkState> GroupTopNTable::GetGlobalSinkState(ClientContext &context) const {
	if (op.group_limit.filter) {
		op.group_limit.filter->Reset();
	}
	return std::make_unique<GroupTopNGlobalSinkState>(context, *this);
}

std::unique_ptr<LocalSinkState> GroupTopNTable::GetLocalSinkState(ExecutionContext &) const {
	return std::make_unique<GroupTopNLocalSinkState>(*this);
}

void GroupTopNTable::ResetGlobalSinkState(ClientContext &, GlobalSinkState &gstate_p, idx_t thread_count) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	gstate.merge.Take();
	gstate.output.reset();
	gstate.bound.boundary.Reset();
	gstate.Reserve(thread_count);
}

void GroupTopNTable::ResetLocalSinkState(ExecutionContext &, GlobalSinkState &, LocalSinkState &lstate_p) const {
	auto &lstate = lstate_p.Cast<GroupTopNLocalSinkState>();
	lstate.group_chunk.Reset();
	lstate.run.reset();
}

void GroupTopNTable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                          DataChunk &payload_input, const std::vector<idx_t> &filter) const {
	auto &gstate = input.global_state.Cast<GroupTopNGlobalSinkState>();
	auto &lstate = input.local_state.Cast<GroupTopNLocalSinkState>();
	if (!lstate.run) {
		lstate.run = std::make_unique<GroupTopNRun>(context.client, *this, gstate);
	}
	PopulateGroupChunk(lstate.group_chunk, chunk);
	lstate.run->Sink(lstate.group_chunk, payload_input, filter);
}

void GroupTopNTable::Combine(ExecutionContext &, GlobalSinkState &gstate, LocalSinkState &lstate_p) const {
	auto &lstate = lstate_p.Cast<GroupTopNLocalSinkState>();
	if (lstate.run) {
		gstate.Cast<GroupTopNGlobalSinkState>().merge.Add(std::move(lstate.run));
	}
}

void GroupTopNTable::Finalize(ClientContext &, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	gstate.output = gstate.merge.Take();
	if (gstate.output) {
		gstate.output->Sort();
	}
	gstate.temporary_memory_state->SetZero();
}

std::unique_ptr<GlobalSourceState> GroupTopNTable::GetGlobalSourceState(ClientContext &) const {
	return std::make_unique<GroupTopNGlobalSourceState>(*this);
}

std::unique_ptr<LocalSourceState> GroupTopNTable::GetLocalSourceState(ExecutionContext &context) const {
	return std::make_unique<GroupTopNLocalSourceState>(context, *this);
}

void GroupTopNTable::ResetGlobalSourceState(ClientContext &, GlobalSourceState &gstate) const {
	gstate.Cast<GroupTopNGlobalSourceState>().next.store(offset, std::memory_order_relaxed);
}

void GroupTopNTable::ResetLocalSourceState(ExecutionContext &, LocalSourceState &lstate_p) const {
	auto &lstate = lstate_p.Cast<GroupTopNLocalSourceState>();
	lstate.aggregate_allocator.Reset();
	lstate.row_state.addresses.reset();
	lstate.scan_chunk.Reset();
}

SourceResultType GroupTopNTable::GetData(ExecutionContext &, DataChunk &chunk, GlobalSinkState &sink_p,
                                         OperatorSourceInput &input) const {
	auto &output = sink_p.Cast<GroupTopNGlobalSinkState>().output;
	auto &gstate = input.global_state.Cast<GroupTopNGlobalSourceState>();
	auto &lstate = input.local_state.Cast<GroupTopNLocalSourceState>();
	const auto begin = gstate.next.load(std::memory_order_relaxed);
	if (!output || begin >= output->Count()) {
		return SourceResultType::FINISHED;
	}
	auto &scan_chunk = lstate.scan_chunk;
	scan_chunk.Reset();
	output->Scan(begin, lstate.rows, gstate.column_ids, scan_chunk, lstate.cast_vectors);
	gstate.next.store(begin + scan_chunk.size(), std::memory_order_relaxed);
	RowOperations::FinalizeStates(lstate.row_state, GetLayout(), lstate.rows, scan_chunk, group_types.size());
	PopulateOutput(scan_chunk, chunk);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData GroupTopNTable::GetProgress(ClientContext &, GlobalSinkState &sink, GlobalSourceState &gstate) const {
	const auto &output = sink.Cast<GroupTopNGlobalSinkState>().output;
	const auto end = output ? output->Count() : 0;
	const auto next = gstate.Cast<GroupTopNGlobalSourceState>().next.load(std::memory_order_relaxed);
	ProgressData progress;
	progress.done = static_cast<double>(MinValue(next, end));
	progress.total = static_cast<double>(MaxValue<idx_t>(end, 1));
	return progress;
}

idx_t GroupTopNTable::MaxThreads(GlobalSinkState &) const {
	return 1;
}

} // namespace duckdb
