#include "iresearch/execution/group_top_n_table.hpp"

#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/partitioned_tuple_data.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/group_limits.hpp"
#include "iresearch/execution/operator/order/physical_top_n.hpp"
#include "iresearch/execution/top_n_rows.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"

#include <algorithm>

namespace duckdb {

namespace {

class GroupTopNRun {
public:
	GroupTopNRun(ClientContext &context, const GroupTopNTable &top_n, irs::GroupBound &bound);

	void Sink(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter);
	void Cut();
	bool IsBetterBaseThan(const GroupTopNRun &other) const {
		return rows.size() > other.rows.size();
	}
	void Merge(GroupTopNRun &other);
	void Sort();

	idx_t Count() const {
		return rows.size();
	}
	void Scan(idx_t offset, Vector &locations, const std::vector<column_t> &column_ids, DataChunk &result,
	          std::vector<std::unique_ptr<Vector>> &cast_vectors) const;

private:
	std::unique_ptr<GroupedAggregateHashTable> CreateTable() const;
	const TupleDataCollection &Groups() const {
		return *table->GetPartitionedData().GetPartitions()[0];
	}
	void CollectRows();
	void DropDeadGroups();

	ClientContext &context;
	const GroupTopNTable &top_n;
	const irs::GroupBound &bound;
	irs::GroupBoundFilter bound_filter;
	irs::BoundedGroups bounded;
	std::unique_ptr<GroupedAggregateHashTable> table;
	std::vector<data_ptr_t> rows;
};

class GroupTopNGlobalSinkState : public GlobalSinkState {
public:
	GroupTopNGlobalSinkState(ClientContext &context, const GroupTopNTable &top_n)
	    : bound(BufferAllocator::Get(context), top_n.group_types, top_n.op.group_limit,
	            TaskScheduler::QueryThreads(context)) {
		D_ASSERT(bound.limit <= STANDARD_VECTOR_SIZE);
	}

	irs::GroupBound bound;
	irs::PairwiseMerge<GroupTopNRun> merge;
	std::unique_ptr<GroupTopNRun> output;
};

GroupTopNRun::GroupTopNRun(ClientContext &context_p, const GroupTopNTable &top_n_p, irs::GroupBound &bound_p)
    : context(context_p), top_n(top_n_p), bound(bound_p), bound_filter(BufferAllocator::Get(context), bound),
      bounded(BufferAllocator::Get(context), bound_p, top_n.group_types, TaskScheduler::QueryThreads(context)),
      table(CreateTable()) {
}

std::unique_ptr<GroupedAggregateHashTable> GroupTopNRun::CreateTable() const {
	static constexpr idx_t DEAD_GROUP_FACTOR = 2;
	const auto groups = DEAD_GROUP_FACTOR * (bound.limit + STANDARD_VECTOR_SIZE);
	return top_n.CreateHT(context, GroupedAggregateHashTable::GetCapacityForCount(groups), 0);
}

void GroupTopNRun::Sink(DataChunk &groups, DataChunk &payload, const std::vector<idx_t> &filter) {
	if (bounded.AddTo(*table, groups, payload, filter) &&
	    table->Count() + STANDARD_VECTOR_SIZE > table->ResizeThreshold()) {
		DropDeadGroups();
	}
}

void GroupTopNRun::CollectRows() {
	rows.resize(table->Count());
	rows.resize(table->GroupRows(rows.data(), rows.size()));
	bound_filter.Keep(Groups(), rows);
}

void GroupTopNRun::DropDeadGroups() {
	static constexpr idx_t COMPACTION_FACTOR = 2;
	CollectRows();
	if (table->GetMaterializedCount() < COMPACTION_FACTOR * table->Capacity()) {
		table->KeepRows(rows.data(), rows.size());
	} else if (table->GetAggregateAllocator()->SizeInBytes() == 0) {
		TupleDataChunkState moved;
		table->CompactRows(moved, rows.data(), rows.size());
	} else {
		auto copy = CreateTable();
		copy->CopyRows(*table, rows.data(), rows.size());
		table = std::move(copy);
	}
	if (2 * rows.size() > table->ResizeThreshold()) {
		table->Resize(2 * table->Capacity());
	}
}

void GroupTopNRun::Cut() {
	rows.clear();
	const auto first_key = bounded.TakeFirstKey();
	if (!first_key.empty() && bound.Contains(first_key)) {
		CollectRows();
	}
}

void GroupTopNRun::Merge(GroupTopNRun &other) {
	bound_filter.Keep(other.Groups(), other.rows);
	if (other.rows.empty()) {
		return;
	}
	DataChunk groups;
	groups.Initialize(BufferAllocator::Get(context), top_n.group_types);
	Vector addresses(LogicalType::POINTER);
	SelectionVector created(STANDARD_VECTOR_SIZE);
	AggregateHTLookupState lookup_state;
	RowOperationsState row_state(*table->GetAggregateAllocator());
	for (idx_t begin = 0; begin < other.rows.size(); begin += STANDARD_VECTOR_SIZE) {
		const auto count = MinValue<idx_t>(other.rows.size() - begin, STANDARD_VECTOR_SIZE);
		Vector sources(LogicalType::POINTER, data_ptr_cast(other.rows.data() + begin), count);
		groups.Reset();
		other.table->GatherGroups(lookup_state, sources, *FlatVector::IncrementalSelectionVector(), count, groups);
		const auto created_count = table->FindOrCreateGroups(groups, addresses, created);
		RowOperations::CombineStates(row_state, *table->GetLayoutPtr(), sources, addresses);
		const auto merged = FlatVector::GetData<data_ptr_t>(addresses);
		for (idx_t i = 0; i < created_count; i++) {
			rows.push_back(merged[created.get_index(i)]);
		}
	}
	table->AdoptAllocators(*other.table);
}

void GroupTopNRun::Sort() {
	rows = irs::FirstRows(BufferAllocator::Get(context), bound, Groups(), rows);
}

void GroupTopNRun::Scan(const idx_t offset, Vector &locations, const std::vector<column_t> &column_ids,
                        DataChunk &result, std::vector<std::unique_ptr<Vector>> &cast_vectors) const {
	const auto count = rows.size() - offset;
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
	    : column_ids(GroupedAggregateHashTable::GroupColumns(top_n.GetLayout())) {
	}

	const std::vector<column_t> column_ids;
	bool finished = false;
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
	gstate.bound.Reset(thread_count);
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
		lstate.run = std::make_unique<GroupTopNRun>(context.client, *this, gstate.bound);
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
}

std::unique_ptr<GlobalSourceState> GroupTopNTable::GetGlobalSourceState(ClientContext &) const {
	return std::make_unique<GroupTopNGlobalSourceState>(*this);
}

std::unique_ptr<LocalSourceState> GroupTopNTable::GetLocalSourceState(ExecutionContext &context) const {
	return std::make_unique<GroupTopNLocalSourceState>(context, *this);
}

void GroupTopNTable::ResetGlobalSourceState(ClientContext &, GlobalSourceState &gstate) const {
	gstate.Cast<GroupTopNGlobalSourceState>().finished = false;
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
	if (gstate.finished || !output || output->Count() <= offset) {
		return SourceResultType::FINISHED;
	}
	auto &scan_chunk = lstate.scan_chunk;
	scan_chunk.Reset();
	output->Scan(offset, lstate.rows, gstate.column_ids, scan_chunk, lstate.cast_vectors);
	gstate.finished = true;
	RowOperations::FinalizeStates(lstate.row_state, GetLayout(), lstate.rows, scan_chunk, group_types.size());
	PopulateOutput(scan_chunk, chunk);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData GroupTopNTable::GetProgress(ClientContext &, GlobalSinkState &, GlobalSourceState &) const {
	return ProgressData {1.0, 1.0, false};
}

idx_t GroupTopNTable::MaxThreads(GlobalSinkState &) const {
	return 1;
}

} // namespace duckdb
