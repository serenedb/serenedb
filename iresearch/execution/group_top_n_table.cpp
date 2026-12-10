#include "iresearch/execution/group_top_n_table.hpp"

#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/partitioned_tuple_data.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/ht_entry.hpp"
#include "iresearch/execution/operator/aggregate/group_limit_bound.hpp"
#include "iresearch/execution/operator/aggregate/group_sort_keys.hpp"
#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/storage/temporary_memory_manager.hpp"
#include "pdqsort.h"

namespace duckdb {

namespace {

constexpr idx_t NARROWING_FACTOR = 2;
constexpr idx_t DEAD_GROUP_FACTOR = 2;
constexpr idx_t COMPACTION_FACTOR = 2;

idx_t RunCapacity(idx_t groups) {
	return GroupedAggregateHashTable::GetCapacityForCount(DEAD_GROUP_FACTOR * (groups + STANDARD_VECTOR_SIZE));
}

unique_ptr<GroupedAggregateHashTable> CreateRunTable(ClientContext &context, const GroupTopNTable &top_n,
                                                     idx_t capacity) {
	auto table = top_n.CreateHT(context, capacity, 0);
	table->RecordNewGroupRows();
	return table;
}

class GroupTopNRun {
public:
	GroupTopNRun(const GroupTopNTable &top_n, const GroupLimitBound &bound,
	             unique_ptr<GroupedAggregateHashTable> table_p)
	    : table(std::move(table_p)), maximum_capacity(RunCapacity(bound.Limit())) {
		new_groups.InitializeEmpty(top_n.group_types);
		ordered.InitializeEmpty(bound.Types());
	}
	virtual ~GroupTopNRun() = default;

	virtual idx_t Count() const = 0;
	virtual void Finish(GroupLimitBound &bound) = 0;
	virtual bool ShouldAbsorb(GroupTopNRun &other) = 0;
	virtual void Merge(GroupLimitBound &bound, GroupTopNRun &other) = 0;

	idx_t Narrow(const GroupLimitBound &bound, DataChunk &groups, SelectionVector &sel, idx_t admitted) {
		const auto identity = admitted == groups.size();
		ordered.ReferenceColumns(groups, bound.Columns());
		if (!identity) {
			ordered.Slice(sel, admitted);
		}
		return NarrowKeys(bound, ordered, sel, identity);
	}

	idx_t Sink(ClientContext &context, const GroupTopNTable &top_n, GroupLimitBound &bound, DataChunk &groups,
	           DataChunk &payload, const unsafe_vector<idx_t> &filter, const SelectionVector &sel, idx_t admitted) {
		const auto created = admitted_groups.Add(*table, groups, payload, filter, sel, admitted);
		if (created == 0) {
			return 0;
		}
		table->SliceNewGroups(new_groups, created);
		ordered.ReferenceColumns(new_groups, bound.Columns());
		Add(bound, ordered, table->NewGroupRows());
		if (table->Capacity() >= maximum_capacity && table->Count() + STANDARD_VECTOR_SIZE > table->ResizeThreshold()) {
			Rebuild(context, top_n, bound);
		}
		return created;
	}

	void Scan(idx_t offset, idx_t count, Vector &row_locations, const vector<column_t> &column_ids, DataChunk &result,
	          vector<unique_ptr<Vector>> &cast_vectors) {
		GetRows(offset, count, FlatVector::GetDataMutable<data_ptr_t>(row_locations));
		FlatVector::SetSize(row_locations, count);
		table->GetPartitionedData().GetPartitions()[0]->Gather(row_locations, *FlatVector::IncrementalSelectionVector(),
		                                                       count, column_ids, result,
		                                                       *FlatVector::IncrementalSelectionVector(), cast_vectors);
	}

	template <typename TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}

protected:
	virtual idx_t NarrowKeys(const GroupLimitBound &bound, DataChunk &keys, SelectionVector &sel, bool identity) = 0;
	virtual void Add(GroupLimitBound &bound, DataChunk &groups, const data_ptr_t *rows) = 0;
	virtual void Prune(GroupLimitBound &bound) = 0;
	virtual void GetRows(idx_t offset, idx_t count, data_ptr_t *rows) const = 0;
	virtual void Relocate(const data_ptr_t *rows) = 0;

	GroupedAggregateHashTable &Table() {
		return *table;
	}

	TupleDataChunkState &MovedRows() {
		if (!moved_rows) {
			moved_rows = make_uniq<TupleDataChunkState>();
		}
		return *moved_rows;
	}

private:
	void Rebuild(ClientContext &context, const GroupTopNTable &top_n, GroupLimitBound &bound) {
		Prune(bound);
		const auto count = Count();
		rows.resize(count);
		GetRows(0, count, rows.data());
		if (table->GetMaterializedCount() < COMPACTION_FACTOR * table->Capacity()) {
			table->KeepRows(rows.data(), count);
			return;
		}
		if (table->GetAggregateAllocator()->SizeInBytes() == 0) {
			table->CompactRows(MovedRows(), rows.data(), count);
		} else {
			auto copy = CreateRunTable(context, top_n, table->Capacity());
			copy->CopyRows(*table, rows.data(), count);
			table = std::move(copy);
		}
		Relocate(rows.data());
	}

	unique_ptr<GroupedAggregateHashTable> table;
	const idx_t maximum_capacity;
	AdmittedGroups admitted_groups;
	DataChunk new_groups;
	DataChunk ordered;
	unique_ptr<TupleDataChunkState> moved_rows;
	unsafe_vector<data_ptr_t> rows;
};

template <typename CODEC>
class GroupTopNKeyRun final : public GroupTopNRun {
public:
	using Key = typename CODEC::Key;

	GroupTopNKeyRun(Allocator &allocator, const GroupTopNTable &top_n, const GroupLimitBound &bound,
	                unique_ptr<GroupedAggregateHashTable> table)
	    : GroupTopNRun(top_n, bound, std::move(table)), buffer(allocator, bound.SortKeyWidth(), bound.Limit()) {
	}

	idx_t Count() const final {
		return buffer.Keys().size();
	}

	void Finish(GroupLimitBound &bound) final {
		string boundary;
		bound.Boundary().Get(boundary);
		buffer.Finish(string_t(boundary));
		PublishLimit(bound);
	}

	bool ShouldAbsorb(GroupTopNRun &other_p) final {
		auto &other = other_p.Cast<GroupTopNKeyRun<CODEC>>();
		if (buffer.Full() && other.buffer.Full()) {
			return !(other.buffer.Keys().back() < buffer.Keys().back());
		}
		return Count() >= other.Count();
	}

	void Merge(GroupLimitBound &bound, GroupTopNRun &other_p) final {
		auto &other = other_p.Cast<GroupTopNKeyRun<CODEC>>();
		auto &keys = buffer.Keys();
		auto &other_keys = other.buffer.Keys();
		if (other_keys.empty() || (buffer.Full() && keys.back() < other_keys.front())) {
			return;
		}
		const auto limit = buffer.Limit();
		vector<Key> merged;
		merged.reserve(MinValue<idx_t>(keys.size() + other_keys.size(), limit));
		vector<idx_t> moved;
		auto &table = Table();
		auto &layout = *table.GetLayoutPtr();
		RowOperationsState row_state(*table.GetAggregateAllocator());
		const auto batch = MinValue<idx_t>(limit, STANDARD_VECTOR_SIZE);
		Vector sources(LogicalType::POINTER, batch);
		Vector targets(LogicalType::POINTER, batch);
		const auto source_data = FlatVector::GetDataMutable<data_ptr_t>(sources);
		const auto target_data = FlatVector::GetDataMutable<data_ptr_t>(targets);
		idx_t pairs = 0;
		const auto combine = [&]() {
			FlatVector::SetSize(sources, pairs);
			FlatVector::SetSize(targets, pairs);
			RowOperations::CombineStates(row_state, layout, sources, targets);
			pairs = 0;
		};
		idx_t l = 0;
		idx_t r = 0;
		while (merged.size() < limit && (l < keys.size() || r < other_keys.size())) {
			if (r == other_keys.size() || (l < keys.size() && keys[l] < other_keys[r])) {
				merged.push_back(keys[l++]);
			} else if (l == keys.size() || other_keys[r] < keys[l]) {
				moved.push_back(merged.size());
				merged.push_back(other_keys[r++]);
			} else {
				source_data[pairs] = other_keys[r++].GetPayload();
				target_data[pairs] = keys[l].GetPayload();
				merged.push_back(keys[l++]);
				if (++pairs == batch) {
					combine();
				}
			}
		}
		if (pairs != 0) {
			combine();
		}
		if (!moved.empty()) {
			vector<data_ptr_t> rows;
			rows.reserve(moved.size());
			for (const auto index : moved) {
				rows.push_back(merged[index].GetPayload());
			}
			table.AppendRows(MovedRows(), rows.data(), rows.size());
			for (idx_t i = 0; i < moved.size(); i++) {
				merged[moved[i]].SetPayload(rows[i]);
			}
		}
		table.AdoptAllocators(other.Table());
		buffer.Replace(std::move(merged));
		PublishLimit(bound);
	}

protected:
	idx_t NarrowKeys(const GroupLimitBound &bound, DataChunk &keys, SelectionVector &sel, bool identity) final {
		const auto count = keys.size();
		D_ASSERT(count > buffer.Limit());
		const auto encoded = buffer.Encode(keys, bound.Order());
		for (idx_t i = 0; i < count; i++) {
			encoded[i].SetPayload(cast_uint64_to_pointer<data_t>(i));
		}
		const auto smallest = SmallestDistinct(encoded, count);
		if (smallest == count) {
			return count;
		}
		static constexpr idx_t BITS = sizeof(uint64_t) * 8;
		uint64_t kept[(STANDARD_VECTOR_SIZE + BITS - 1) / BITS] {};
		for (idx_t i = 0; i < smallest; i++) {
			const auto position = cast_pointer_to_uint64(encoded[i].GetPayload());
			kept[position / BITS] |= uint64_t(1) << (position % BITS);
		}
		const auto selected = sel.SelectMask(kept, count, identity ? nullptr : &sel);
		D_ASSERT(selected == smallest);
		return selected;
	}

	void Add(GroupLimitBound &bound, DataChunk &groups, const data_ptr_t *rows) final {
		const auto count = groups.size();
		const auto encoded = buffer.Encode(groups, bound.Order());
		for (idx_t i = 0; i < count; i++) {
			encoded[i].SetPayload(rows[i]);
		}
		if (buffer.Add(encoded, count)) {
			PublishLimit(bound);
		}
	}

	void Prune(GroupLimitBound &bound) final {
		buffer.Compact();
		PublishLimit(bound);
	}

	void GetRows(idx_t offset, idx_t count, data_ptr_t *rows) const final {
		auto &keys = buffer.Keys();
		for (idx_t i = 0; i < count; i++) {
			rows[i] = keys[offset + i].GetPayload();
		}
	}

	void Relocate(const data_ptr_t *rows) final {
		buffer.SetPayloads(rows);
	}

private:
	void PublishLimit(GroupLimitBound &bound) {
		if (buffer.Full()) {
			bound.PublishKey(buffer.LimitBytes());
		}
	}

	idx_t SmallestDistinct(Key *first, idx_t count) {
		const auto end = first + count;
		const auto limit = buffer.Limit();
		idx_t distinct = 0;
		auto sorted = first;
		for (auto window = limit + 1;; window *= 2) {
			const auto last = first + MinValue(window, count);
			duckdb_pdqsort::nth_element_branchless(sorted, last - 1, end);
			duckdb_pdqsort::pdqsort_branchless(sorted, last);
			for (; sorted != last; ++sorted) {
				if ((sorted == first || *(sorted - 1) < *sorted) && ++distinct > limit) {
					return NumericCast<idx_t>(sorted - first);
				}
			}
			if (last == end) {
				return count;
			}
		}
	}

	GroupSortKeyBuffer<CODEC> buffer;
};

unique_ptr<GroupTopNRun> CreateGroupTopNRun(ClientContext &context, const GroupTopNTable &top_n,
                                            const GroupLimitBound &bound) {
	auto table = CreateRunTable(context, top_n, RunCapacity(MinValue<idx_t>(bound.Limit(), STANDARD_VECTOR_SIZE)));
	return CreateForSortKeyWidth<GroupTopNKeyRun, GroupTopNRun, SortKeyType::PAYLOAD_FIXED_16,
	                             SortKeyType::PAYLOAD_FIXED_24, SortKeyType::PAYLOAD_FIXED_32>(
	    bound.SortKeyWidth(), BufferAllocator::Get(context), top_n, bound, std::move(table));
}

class GroupTopNGlobalSinkState : public GlobalSinkState {
public:
	GroupTopNGlobalSinkState(ClientContext &context_p, const GroupTopNTable &top_n)
	    : context(context_p), temporary_memory_state(TemporaryMemoryManager::Get(context).Register(context)),
	      bound(GroupLimitBound::TryCreate(top_n.group_types, top_n.op.group_limit)),
	      row_width(top_n.GetLayout().GetRowWidth()) {
		D_ASSERT(bound);
		Reserve(TaskScheduler::QueryThreads(context));
	}

	void Reserve(idx_t threads) {
		const auto limit = bound->Limit();
		temporary_memory_state->SetMinimumReservation(
		    threads * RunMemory(RunCapacity(MinValue<idx_t>(limit, STANDARD_VECTOR_SIZE))));
		temporary_memory_state->SetRemainingSizeAndUpdateReservation(context, threads * RunMemory(RunCapacity(limit)));
	}

	ClientContext &context;
	unique_ptr<TemporaryMemoryState> temporary_memory_state;
	unique_ptr<GroupLimitBound> bound;
	const idx_t row_width;
	unique_ptr<GroupTopNRun> run DUCKDB_GUARDED_BY(lock);
	unique_ptr<GroupTopNRun> output;

private:
	idx_t RunMemory(idx_t capacity) const {
		const auto rows = COMPACTION_FACTOR * capacity + GroupedAggregateHashTable::ResizeThreshold(capacity);
		return rows * row_width + capacity * sizeof(ht_entry_t);
	}
};

class GroupTopNLocalSinkState : public LocalSinkState {
public:
	explicit GroupTopNLocalSinkState(const GroupTopNTable &top_n) {
		group_chunk.InitializeEmpty(top_n.group_types);
	}

	DataChunk group_chunk;
	SelectionVector sel {STANDARD_VECTOR_SIZE};
	unique_ptr<GroupLimitBoundFilter> admission;
	unique_ptr<GroupTopNRun> run;
	bool narrow = true;
};

class GroupTopNGlobalSourceState : public GlobalSourceState {
public:
	explicit GroupTopNGlobalSourceState(const GroupTopNTable &top_n)
	    : column_ids(GroupedAggregateHashTable::GroupColumns(top_n.GetLayout())), next(top_n.Offset()) {
	}

	const vector<column_t> column_ids;
	idx_t next;
};

class GroupTopNLocalSourceState : public LocalSourceState {
public:
	GroupTopNLocalSourceState(ExecutionContext &context, const GroupTopNTable &top_n)
	    : layout(top_n.GetLayout().Copy()), aggregate_allocator(BufferAllocator::Get(context.client)),
	      row_state(aggregate_allocator), rows(LogicalType::POINTER) {
		scan_chunk.Initialize(BufferAllocator::Get(context.client), top_n.ScanChunkTypes());
		cast_vectors.resize(top_n.group_types.size());
	}

	TupleDataLayout layout;
	ArenaAllocator aggregate_allocator;
	RowOperationsState row_state;
	DataChunk scan_chunk;
	Vector rows;
	vector<unique_ptr<Vector>> cast_vectors;
};

} // namespace

GroupTopNTable::GroupTopNTable(GroupingSet &grouping_set_p, const GroupedAggregateData &op_p,
                               TupleDataValidityType group_validity_p, idx_t offset_p)
    : GroupingSetTable(grouping_set_p, op_p, group_validity_p), offset(offset_p) {
}

void GroupTopNTable::AddParams(InsertionOrderPreservingMap<string> &result) const {
	auto &group_limit = op.group_limit;
	vector<PhysicalTopN::OrderParam> order_params;
	for (idx_t i = 0; i < group_limit.columns.size(); i++) {
		order_params.emplace_back(op.groups[group_limit.columns[i]]->ToString(), group_limit.order[i].order_type);
	}
	PhysicalTopN::TopNParamsToString(result, group_limit.limit.GetIndex() - offset, offset, order_params);
}

unique_ptr<GlobalSinkState> GroupTopNTable::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<GroupTopNGlobalSinkState>(context, *this);
}

unique_ptr<LocalSinkState> GroupTopNTable::GetLocalSinkState(ExecutionContext &) const {
	return make_uniq<GroupTopNLocalSinkState>(*this);
}

void GroupTopNTable::ResetGlobalSinkState(ClientContext &, GlobalSinkState &gstate_p, idx_t thread_count) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	{
		const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
		gstate.run.reset();
	}
	gstate.output.reset();
	gstate.bound->Reset();
	gstate.Reserve(thread_count);
}

void GroupTopNTable::ResetLocalSinkState(ExecutionContext &, GlobalSinkState &, LocalSinkState &lstate_p) const {
	auto &lstate = lstate_p.Cast<GroupTopNLocalSinkState>();
	lstate.group_chunk.Reset();
	lstate.run.reset();
}

void GroupTopNTable::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                          DataChunk &payload_input, const unsafe_vector<idx_t> &filter) const {
	auto &gstate = input.global_state.Cast<GroupTopNGlobalSinkState>();
	auto &lstate = input.local_state.Cast<GroupTopNLocalSinkState>();
	auto &bound = *gstate.bound;
	if (!lstate.admission) {
		lstate.admission = make_uniq<GroupLimitBoundFilter>(BufferAllocator::Get(context.client), bound);
	}
	auto &group_chunk = lstate.group_chunk;
	PopulateGroupChunk(group_chunk, chunk);
	auto &sel = lstate.sel;
	auto admitted = lstate.admission->Admit(bound, group_chunk, sel);
	if (admitted == 0) {
		return;
	}
	if (!lstate.run) {
		lstate.run = CreateGroupTopNRun(context.client, *this, bound);
		lstate.narrow = true;
	}
	auto &run = *lstate.run;
	if (lstate.narrow && admitted > NARROWING_FACTOR * bound.Limit()) {
		const auto kept = run.Narrow(bound, group_chunk, sel, admitted);
		lstate.narrow = NARROWING_FACTOR * kept <= admitted;
		admitted = kept;
	}
	const auto new_groups = run.Sink(context.client, *this, bound, group_chunk, payload_input, filter, sel, admitted);
	lstate.narrow = lstate.narrow || new_groups > NARROWING_FACTOR * bound.Limit();
}

void GroupTopNTable::Combine(ExecutionContext &, GlobalSinkState &gstate_p, LocalSinkState &lstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	auto &lstate = lstate_p.Cast<GroupTopNLocalSinkState>();
	if (!lstate.run) {
		return;
	}
	auto &bound = *gstate.bound;
	auto run = std::move(lstate.run);
	run->Finish(bound);
	while (true) {
		unique_ptr<GroupTopNRun> other;
		{
			const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
			if (!gstate.run) {
				gstate.run = std::move(run);
				return;
			}
			other = std::move(gstate.run);
		}
		if (!run->ShouldAbsorb(*other)) {
			std::swap(run, other);
		}
		run->Merge(bound, *other);
	}
}

void GroupTopNTable::Finalize(ClientContext &, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSinkState>();
	const annotated_lock_guard<annotated_mutex> guard {gstate.lock};
	gstate.output = std::move(gstate.run);
	gstate.temporary_memory_state->SetZero();
}

void GroupTopNTable::SetMultiScan(GlobalSinkState &) const {
}

unique_ptr<GlobalSourceState> GroupTopNTable::GetGlobalSourceState(ClientContext &) const {
	return make_uniq<GroupTopNGlobalSourceState>(*this);
}

unique_ptr<LocalSourceState> GroupTopNTable::GetLocalSourceState(ExecutionContext &context) const {
	return make_uniq<GroupTopNLocalSourceState>(context, *this);
}

void GroupTopNTable::ResetGlobalSourceState(ClientContext &, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSourceState>();
	gstate.next = offset;
}

void GroupTopNTable::ResetLocalSourceState(ExecutionContext &, LocalSourceState &lstate_p) const {
	auto &lstate = lstate_p.Cast<GroupTopNLocalSourceState>();
	lstate.aggregate_allocator.Reset();
	lstate.row_state.addresses.reset();
	lstate.scan_chunk.Reset();
}

SourceResultType GroupTopNTable::GetData(ExecutionContext &, DataChunk &chunk, GlobalSinkState &sink_p,
                                         OperatorSourceInput &input) const {
	auto &sink = sink_p.Cast<GroupTopNGlobalSinkState>();
	auto &gstate = input.global_state.Cast<GroupTopNGlobalSourceState>();
	auto &lstate = input.local_state.Cast<GroupTopNLocalSourceState>();
	const auto end = sink.output ? sink.output->Count() : 0;
	if (gstate.next >= end) {
		return SourceResultType::FINISHED;
	}
	const auto count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, end - gstate.next);
	auto &scan_chunk = lstate.scan_chunk;
	scan_chunk.Reset();
	sink.output->Scan(gstate.next, count, lstate.rows, gstate.column_ids, scan_chunk, lstate.cast_vectors);
	gstate.next += count;
	scan_chunk.SetChildCardinality(count);
	RowOperations::FinalizeStates(lstate.row_state, lstate.layout, lstate.rows, scan_chunk, group_types.size());
	PopulateOutput(scan_chunk, chunk);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData GroupTopNTable::GetProgress(ClientContext &, GlobalSinkState &sink_p, GlobalSourceState &gstate_p) const {
	auto &sink = sink_p.Cast<GroupTopNGlobalSinkState>();
	auto &gstate = gstate_p.Cast<GroupTopNGlobalSourceState>();
	const auto end = sink.output ? sink.output->Count() : 0;
	ProgressData progress;
	progress.done = static_cast<double>(MinValue(gstate.next, end));
	progress.total = static_cast<double>(MaxValue<idx_t>(end, 1));
	return progress;
}

idx_t GroupTopNTable::MaxThreads(GlobalSinkState &) const {
	return 1;
}

} // namespace duckdb
