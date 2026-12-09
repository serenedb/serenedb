#include "iresearch/execution/operator/persistent/physical_update.hpp"

#include "iresearch/catalog/catalog_entry/duck_table_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/row_id_deduplicator.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/storage/data_table.hpp"
#include "iresearch/storage/table/data_table_info.hpp"
#include "iresearch/storage/table/delete_state.hpp"
#include "iresearch/storage/table/scan_state.hpp"
#include "iresearch/storage/table/update_state.hpp"
#include "iresearch/transaction/duck_transaction.hpp"

namespace duckdb {

PhysicalUpdate::PhysicalUpdate(PhysicalPlan &physical_plan, vector<LogicalType> types, DuckTableEntry &tableref,
                               DataTable &table, vector<PhysicalIndex> columns,
                               vector<unique_ptr<Expression>> expressions,
                               vector<unique_ptr<Expression>> bound_defaults,
                               vector<unique_ptr<BoundConstraint>> bound_constraints, idx_t estimated_cardinality,
                               bool return_chunk, bool capture_old_rows, vector<idx_t> old_row_columns,
                               RowIdHandling row_id_handling)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::UPDATE, std::move(types), estimated_cardinality),
      tableref(tableref), table(table), columns(std::move(columns)), expressions(std::move(expressions)),
      bound_defaults(std::move(bound_defaults)), bound_constraints(std::move(bound_constraints)),
      return_chunk(return_chunk), capture_old_rows(capture_old_rows), old_row_columns(std::move(old_row_columns)),
      row_id_handling(row_id_handling) {
}

void PhysicalUpdate::InitializeDelAndInsert(const vector<idx_t> &old_value_positions_p,
                                            const vector<idx_t> &old_value_inputs_p, bool in_place_unchanged_rows_p) {
	D_ASSERT(old_value_positions_p.size() == old_value_inputs_p.size());
	old_value_positions = old_value_positions_p;
	old_value_inputs = old_value_inputs_p;
	in_place_unchanged_rows = in_place_unchanged_rows_p;
	for (idx_t i = 0; i < old_value_positions.size(); i++) {
		if (old_value_inputs[i] == DConstants::INVALID_INDEX) {
			fetched_old_value_columns.emplace_back(columns[old_value_positions[i]].index);
		}
	}
	if (!in_place_unchanged_rows) {
		return;
	}
	for (idx_t i = 0, next = 0; i < update_column_count; i++) {
		if (next < old_value_positions.size() && old_value_positions[next] == i) {
			next++;
			continue;
		}
		in_place_positions.push_back(i);
		in_place_columns.push_back(columns[i]);
	}
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class UpdateGlobalState : public GlobalSinkState {
public:
	explicit UpdateGlobalState(ClientContext &context, const vector<LogicalType> &return_types,
	                           RowIdHandling row_id_handling)
	    : updated_count(0), return_collection(context, return_types) {
		if (row_id_handling != RowIdHandling::ASSUME_UNIQUE) {
			updated_rows = make_uniq<RowIdDeduplicator>(context, vector<LogicalType> {LogicalType::ROW_TYPE});
		}
	}

	mutex lock;
	atomic<idx_t> updated_count;
	unique_ptr<RowIdDeduplicator> updated_rows;
	ColumnDataCollection return_collection;
};

class UpdateLocalState : public LocalSinkState {
public:
	UpdateLocalState(ClientContext &context, const vector<unique_ptr<Expression>> &expressions,
	                 const vector<LogicalType> &table_types, const vector<unique_ptr<Expression>> &bound_defaults,
	                 const vector<unique_ptr<BoundConstraint>> &bound_constraints, bool capture_old_rows,
	                 const vector<PhysicalIndex> &columns, idx_t update_column_count)
	    : default_executor(context, bound_defaults), bound_constraints(bound_constraints) {
		// Initialize the update chunk.
		auto &allocator = Allocator::Get(context);
		vector<LogicalType> update_types;
		update_types.reserve(expressions.size());
		for (auto &expr : expressions) {
			update_types.push_back(expr->GetReturnType());
		}
		update_chunk.Initialize(allocator, update_types);

		if (update_column_count != 0) {
			write_columns.assign(columns.begin(), columns.begin() + NumericCast<int64_t>(update_column_count));
			vector<LogicalType> write_types(update_types.begin(),
			                                update_types.begin() + NumericCast<int64_t>(update_column_count));
			write_chunk.Initialize(allocator, write_types);
		}

		// Initialize the mock and delete chunk.
		mock_chunk.Initialize(allocator, table_types);
		delete_chunk.InitializeEmpty(table_types);

		// When capturing OLD rows, the return chunk holds the NEW image followed by the OLD image.
		if (capture_old_rows) {
			vector<LogicalType> combined_types(table_types);
			combined_types.insert(combined_types.end(), table_types.begin(), table_types.end());
			combined_chunk.Initialize(allocator, combined_types);
		}
	}

	DataChunk update_chunk;
	vector<PhysicalIndex> write_columns;
	DataChunk write_chunk;
	DataChunk mock_chunk;
	DataChunk delete_chunk;
	DataChunk combined_chunk;
	DataChunk old_values;
	DataChunk fetched_old_values;
	DataChunk in_place_chunk;
	SelectionVector unchanged_sel;
	SelectionVector next_sel;
	SelectionVector changed_sel;
	ExpressionExecutor default_executor;
	unique_ptr<TableDeleteState> delete_state;
	unique_ptr<TableUpdateState> update_state;
	const vector<unique_ptr<BoundConstraint>> &bound_constraints;

	TableDeleteState &GetDeleteState(DataTable &table, TableCatalogEntry &tableref, ClientContext &context) {
		if (!delete_state) {
			delete_state = table.InitializeDelete(tableref, context, bound_constraints);
		}
		return *delete_state;
	}

	TableUpdateState &GetUpdateState(DataTable &table, TableCatalogEntry &tableref, ClientContext &context) {
		if (!update_state) {
			update_state = table.InitializeUpdate(tableref, context, bound_constraints);
		}
		return *update_state;
	}
};

// Append one return-chunk row set: the NEW image (already arranged in table order) followed by the OLD image,
// sourced from the captured OLD columns of the input chunk. old_row_columns[c] is the input-chunk index of the
// c-th physical column's captured OLD value. When a selection vector is given (del+insert dedup), it is applied
// to the OLD columns so their cardinality matches the NEW image.
void PhysicalUpdate::AppendReturnRows(ColumnDataCollection &collection, DataChunk &combined, DataChunk &new_image,
                                      DataChunk &input, idx_t new_col_count, const vector<idx_t> &old_row_columns,
                                      idx_t count, optional_ptr<const SelectionVector> sel) {
	combined.Reset();
	for (idx_t c = 0; c < new_col_count; c++) {
		combined.data[c].Reference(new_image.data[c]);
		auto &old_source = input.data[old_row_columns[c]];
		if (sel) {
			combined.data[new_col_count + c].Slice(old_source, *sel, count);
		} else {
			combined.data[new_col_count + c].Reference(old_source);
		}
	}
	combined.CheckCardinality(count);
	collection.Append(combined);
}

// Arrange the columns in the standard table order, then validate + set the cardinality from the referenced columns.
// The del+insert path projects every table column (it re-inserts the full row), so all are referenced.
static void ArrangeTableColumns(DataChunk &mock_chunk, const vector<PhysicalIndex> &columns, DataChunk &update_chunk,
                                idx_t count) {
	for (idx_t i = 0; i < columns.size(); i++) {
		mock_chunk.data[columns[i].index].Reference(update_chunk.data[i]);
	}
	mock_chunk.CheckCardinality(count);
}

// Updates in place the rows whose indexed values the update leaves unchanged and returns their count; the other rows
// remain in update_chunk, row_ids and old_values for the DELETE + INSERT.
static idx_t UpdateUnchangedRows(const PhysicalUpdate &op, ExecutionContext &context, UpdateLocalState &state,
                                 DataChunk &update_chunk, Vector &row_ids, idx_t count) {
	auto &old_values = state.old_values;
	idx_t unchanged = count;
	optional_ptr<const SelectionVector> sel;
	for (idx_t i = 0; i < op.old_value_positions.size() && unchanged > 0; i++) {
		unchanged = VectorOperations::NotDistinctFrom(update_chunk.data[op.old_value_positions[i]], old_values.data[i],
		                                              sel, unchanged, &state.next_sel, nullptr);
		std::swap(state.unchanged_sel, state.next_sel);
		sel = &state.unchanged_sel;
	}
	if (unchanged == 0) {
		return 0;
	}

	idx_t changed = 0;
	for (idx_t row = 0, next = 0; row < count; row++) {
		if (next < unchanged && state.unchanged_sel.get_index(next) == row) {
			next++;
		} else {
			state.changed_sel.set_index(changed++, row);
		}
	}

	auto &values = state.in_place_chunk;
	for (idx_t i = 0; i < op.in_place_positions.size(); i++) {
		values.data[i].Slice(update_chunk.data[op.in_place_positions[i]], state.unchanged_sel, unchanged);
	}
	values.CheckCardinality(unchanged);
	Vector unchanged_row_ids(row_ids, state.unchanged_sel, unchanged);
	auto &update_state = state.GetUpdateState(op.table, op.tableref, context.client);
	op.table.Update(update_state, context.client, op.tableref, unchanged_row_ids, op.in_place_columns, values);
	if (changed != 0) {
		update_chunk.Slice(state.changed_sel, changed);
		row_ids.Slice(state.changed_sel, changed);
		old_values.Slice(state.changed_sel, changed);
	}
	return unchanged;
}

SinkResultType PhysicalUpdate::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &g_state = input.global_state.Cast<UpdateGlobalState>();
	auto &l_state = input.local_state.Cast<UpdateLocalState>();

	auto &progress_callback = ClientConfig::GetConfig(context.client).sink_progress_callback;
	if (progress_callback) {
		progress_callback(chunk.size(), chunk.GetAllocationSize());
	}

	chunk.Flatten();
	l_state.default_executor.SetChunk(chunk);

	DataChunk &update_chunk = l_state.update_chunk;
	update_chunk.Reset();

	for (idx_t i = 0; i < expressions.size(); i++) {
		// Default expression, set to the default value of the column.
		if (expressions[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			l_state.default_executor.ExecuteExpression(columns[i].index, update_chunk.data[i]);
			continue;
		}

		D_ASSERT(expressions[i]->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &binding = expressions[i]->Cast<BoundReferenceExpression>();
		update_chunk.data[i].Reference(chunk.data[binding.Index()]);
	}

	auto &row_ids = chunk.data[chunk.ColumnCount() - 1];
	DataChunk &mock_chunk = l_state.mock_chunk;

	// Regular in-place update.
	if (!update_is_del_and_insert) {
		// Apply the duplicate row-id policy: ASSUME_UNIQUE keeps the lock-free path; KEEP_FIRST (UPDATE ... FROM)
		// deduplicates so each row is updated at most once, keeping RETURNING and transition tables predictable.
		idx_t update_count = update_chunk.size();
		SelectionVector sel;
		Vector update_row_ids(Vector::Ref(row_ids));
		const bool deduplicate = row_id_handling != RowIdHandling::ASSUME_UNIQUE;
		if (deduplicate) {
			sel.Initialize(update_chunk.size());
			lock_guard<mutex> glock(g_state.lock);
			D_ASSERT(g_state.updated_rows);
			update_count = g_state.updated_rows->Register(row_ids, update_chunk.size(), sel);
			if (update_count != update_chunk.size()) {
				update_chunk.Slice(sel, update_count);
				update_row_ids.Slice(row_ids, sel, update_count);
			}
		}

		if (return_chunk) {
			// (re)reference all output columns first, then validate + set the cardinality. mock_chunk is not reset
			// here, but with return_chunk the update projects every table column, so all columns are referenced.
			for (idx_t i = 0; i < columns.size(); i++) {
				mock_chunk.data[columns[i].index].Reference(update_chunk.data[i]);
			}
			mock_chunk.CheckCardinality(update_count);
		}
		auto &update_state = l_state.GetUpdateState(table, tableref, context.client);
		if (update_column_count == 0) {
			table.Update(update_state, context.client, tableref, update_row_ids, columns, update_chunk);
		} else {
			auto &write_chunk = l_state.write_chunk;
			write_chunk.Reset();
			for (idx_t i = 0; i < update_column_count; i++) {
				write_chunk.data[i].Reference(update_chunk.data[i]);
			}
			write_chunk.SetCardinality(update_chunk.size());
			table.Update(update_state, context.client, tableref, update_row_ids, l_state.write_columns, write_chunk);
		}

		if (return_chunk) {
			lock_guard<mutex> glock(g_state.lock);
			if (capture_old_rows) {
				// When we deduplicated, apply the selection vector to the OLD columns so they line up with NEW.
				AppendReturnRows(g_state.return_collection, l_state.combined_chunk, mock_chunk, chunk,
				                 mock_chunk.ColumnCount(), old_row_columns, update_count, deduplicate ? &sel : nullptr);
			} else {
				g_state.return_collection.Append(mock_chunk);
			}
		}
		g_state.updated_count += update_count;
		return SinkResultType::NEED_MORE_INPUT;
	}

	// We update an index or a complex type, so we need to split the UPDATE into DELETE + INSERT.

	// Apply the duplicate row-id policy. This path holds the lock for its whole body (the append is serialized),
	// so deduplication runs under it. ASSUME_UNIQUE (plain UPDATE and MERGE-driven updates) keeps every row;
	// KEEP_FIRST (UPDATE ... FROM) drops repeated row-ids so we never delete+insert the same row twice.
	SelectionVector sel(update_chunk.size());
	lock_guard<mutex> glock(g_state.lock);
	idx_t update_count = update_chunk.size();
	const bool deduplicate = row_id_handling != RowIdHandling::ASSUME_UNIQUE;
	if (deduplicate) {
		D_ASSERT(g_state.updated_rows);
		update_count = g_state.updated_rows->Register(row_ids, update_chunk.size(), sel);
	}

	// The update chunk now contains exactly those rows that we are deleting.
	Vector del_row_ids(Vector::Ref(row_ids));
	const bool sliced = deduplicate && update_count != update_chunk.size();
	if (sliced) {
		update_chunk.Slice(sel, update_count);
		del_row_ids.Slice(row_ids, sel, update_count);
	}

	// Every row is returned with its new values, whether it is updated in place or deleted and inserted.
	if (return_chunk) {
		ArrangeTableColumns(mock_chunk, columns, update_chunk, update_count);
		if (capture_old_rows) {
			// Apply the dedup selection vector to the OLD columns so they line up with the NEW image.
			AppendReturnRows(g_state.return_collection, l_state.combined_chunk, mock_chunk, chunk,
			                 mock_chunk.ColumnCount(), old_row_columns, update_count, deduplicate ? &sel : nullptr);
		} else {
			g_state.return_collection.Append(mock_chunk);
		}
	}

	idx_t unchanged_count = 0;
	if (!old_value_positions.empty()) {
		auto &fetched = l_state.fetched_old_values;
		if (!fetched_old_value_columns.empty()) {
			// Flatten first because deduplication slices del_row_ids into a dictionary vector, which Fetch cannot read.
			del_row_ids.Flatten();
			fetched.Reset();
			ColumnFetchState fetch_state;
			table.Fetch(DuckTransaction::Get(context.client, table.db), fetched, fetched_old_value_columns, del_row_ids,
			            update_count, fetch_state);
		}
		auto &old_values = l_state.old_values;
		old_values.Reset();
		for (idx_t i = 0, fetched_index = 0; i < old_value_positions.size(); i++) {
			if (old_value_inputs[i] == DConstants::INVALID_INDEX) {
				old_values.data[i].Reference(fetched.data[fetched_index++]);
			} else if (sliced) {
				old_values.data[i].Slice(chunk.data[old_value_inputs[i]], sel, update_count);
			} else {
				old_values.data[i].Reference(chunk.data[old_value_inputs[i]]);
			}
		}
		old_values.CheckCardinality(update_count);
		if (in_place_unchanged_rows) {
			unchanged_count = UpdateUnchangedRows(*this, context, l_state, update_chunk, del_row_ids, update_count);
			update_count -= unchanged_count;
			if (update_count == 0) {
				g_state.updated_count += unchanged_count;
				return SinkResultType::NEED_MORE_INPUT;
			}
		}
	}

	auto &delete_state = l_state.GetDeleteState(table, tableref, context.client);
	table.Delete(delete_state, context.client, tableref, del_row_ids, update_count);

	ArrangeTableColumns(mock_chunk, columns, update_chunk, update_count);
	// The delete indexes read the previous values of the deleted rows: the read ones of the columns we set, and
	// those the mock chunk holds for the other columns.
	auto &delete_chunk = old_value_positions.empty() ? mock_chunk : l_state.delete_chunk;
	if (!old_value_positions.empty()) {
		delete_chunk.Reset();
		for (idx_t i = 0; i < mock_chunk.ColumnCount(); i++) {
			delete_chunk.data[i].Reference(mock_chunk.data[i]);
		}
		for (idx_t i = 0; i < old_value_positions.size(); i++) {
			delete_chunk.data[columns[old_value_positions[i]].index].Reference(l_state.old_values.data[i]);
		}
		delete_chunk.CheckCardinality(update_count);
	}

	table.LocalAppend(tableref, context.client, mock_chunk, bound_constraints, del_row_ids, delete_chunk);

	g_state.updated_count += unchanged_count + update_count;
	return SinkResultType::NEED_MORE_INPUT;
}

unique_ptr<GlobalSinkState> PhysicalUpdate::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<UpdateGlobalState>(context, GetTypes(), row_id_handling);
}

unique_ptr<LocalSinkState> PhysicalUpdate::GetLocalSinkState(ExecutionContext &context) const {
	auto state = make_uniq<UpdateLocalState>(context.client, expressions, table.GetTypes(), bound_defaults,
	                                         bound_constraints, capture_old_rows, columns, update_column_count);
	if (old_value_positions.empty()) {
		return std::move(state);
	}
	auto table_types = table.GetTypes();
	vector<LogicalType> old_value_types;
	for (auto position : old_value_positions) {
		old_value_types.push_back(table_types[columns[position].index]);
	}
	state->old_values.InitializeEmpty(old_value_types);
	if (!fetched_old_value_columns.empty()) {
		vector<LogicalType> fetched_types;
		for (auto &column : fetched_old_value_columns) {
			fetched_types.push_back(table_types[column.GetPrimaryIndex()]);
		}
		state->fetched_old_values.Initialize(Allocator::Get(context.client), fetched_types);
	}
	if (in_place_unchanged_rows) {
		vector<LogicalType> in_place_types;
		for (auto &column : in_place_columns) {
			in_place_types.push_back(table_types[column.index]);
		}
		state->in_place_chunk.InitializeEmpty(in_place_types);
		state->unchanged_sel.Initialize();
		state->next_sel.Initialize();
		state->changed_sel.Initialize();
	}
	return std::move(state);
}

SinkCombineResultType PhysicalUpdate::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &client_profiler = QueryProfiler::Get(context.client);
	context.thread.profiler.Flush(*this);
	client_profiler.Flush(context.thread.profiler);
	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class UpdateSourceState : public GlobalSourceState {
public:
	explicit UpdateSourceState(const PhysicalUpdate &op) : total_rows(1), rows_scanned(0) {
		if (op.return_chunk) {
			D_ASSERT(op.sink_state);
			auto &g = op.sink_state->Cast<UpdateGlobalState>();
			g.return_collection.InitializeScan(scan_state);
			total_rows = g.return_collection.Count();
		}
	}

	ColumnDataScanState scan_state;
	idx_t total_rows;
	atomic<idx_t> rows_scanned;
};

unique_ptr<GlobalSourceState> PhysicalUpdate::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<UpdateSourceState>(*this);
}

ProgressData PhysicalUpdate::GetProgress(ClientContext &context, GlobalSourceState &gstate) const {
	auto &state = gstate.Cast<UpdateSourceState>();
	ProgressData progress;
	progress.total = double(MaxValue<idx_t>(state.total_rows, 1));
	progress.done = state.total_rows == 0 ? 1.0 : double(state.rows_scanned.load(std::memory_order_relaxed));
	return progress;
}

SourceResultType PhysicalUpdate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &state = input.global_state.Cast<UpdateSourceState>();
	auto &g = sink_state->Cast<UpdateGlobalState>();
	if (!return_chunk) {
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(g.updated_count.load())));
		state.rows_scanned.store(1, std::memory_order_relaxed);
		return SourceResultType::FINISHED;
	}

	g.return_collection.Scan(state.scan_state, chunk);
	state.rows_scanned.fetch_add(chunk.size(), std::memory_order_relaxed);

	return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
}

} // namespace duckdb
