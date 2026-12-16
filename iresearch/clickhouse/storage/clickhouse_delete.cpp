#include "iresearch/clickhouse/storage/clickhouse_delete.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_transaction.hpp"
#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"
#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_types.hpp"

#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

#include <clickhouse/client.h>
#include <clickhouse/exceptions.h>

namespace duckdb {

ClickHouseDelete::ClickHouseDelete(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                                   idx_t row_id_index, std::string pk_column)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(table),
      row_id_index(row_id_index), pk_column(std::move(pk_column)) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class ClickHouseDeleteGlobalState : public GlobalSinkState {
public:
	explicit ClickHouseDeleteGlobalState(ClickHouseTableEntry &table) : table(table), delete_count(0) {
	}

	ClickHouseTableEntry &table;
	//! Rowid of every matched row, buffered until Finalize. A single mutation keeps the
	//! statement atomic, and the shared-key coverage guard must see ALL matched rows at
	//! once -- per-batch verification would falsely refuse a key whose rows straddle a
	//! batch boundary.
	std::vector<int64_t> ids;
	idx_t delete_count;
	std::string pk_column;
};

std::unique_ptr<GlobalSinkState> ClickHouseDelete::GetGlobalSinkState(ClientContext &context) const {
	auto &ch_table = table.Cast<ClickHouseTableEntry>();
	auto result = std::make_unique<ClickHouseDeleteGlobalState>(ch_table);
	result->pk_column = pk_column;
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType ClickHouseDelete::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<ClickHouseDeleteGlobalState>();

	chunk.Flatten();
	auto &row_identifiers = chunk.data[row_id_index];
	auto row_data = FlatVector::GetData<int64_t>(row_identifiers);
	for (idx_t i = 0; i < chunk.size(); i++) {
		gstate.ids.push_back(row_data[i]);
	}
	gstate.delete_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType ClickHouseDelete::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                            OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<ClickHouseDeleteGlobalState>();
	if (gstate.ids.empty()) {
		return SinkFinalizeType::READY;
	}

	// Deleting by key removes every row of that key, so duplicate occurrences (rows
	// sharing a non-unique key) collapse into one IN entry; the coverage guard still
	// compares against the pre-dedup matched-row count.
	irs::containers::NodeHashSet<int64_t> seen;
	std::string id_list;
	for (auto id : gstate.ids) {
		if (!seen.insert(id).second) {
			continue;
		}
		absl::StrAppend(&id_list, id_list.empty() ? "" : ",", id);
	}

	auto &transaction = ClickHouseTransaction::Get(context, gstate.table.catalog);
	auto &connection = transaction.GetConnection();
	// Guard against deleting rows that merely share a (non-unique) key value. Very
	// large id lists can exceed the server's max_query_size -- a loud error
	// (per-statement settings would lift it).
	VerifyRowIdCoverage(context, connection, gstate.table.database, gstate.table.table, gstate.pk_column, id_list,
	                    seen.size(), "DELETE");
	std::string sql = absl::StrCat("ALTER TABLE ", ClickHouseQuoteIdentifier(gstate.table.database), ".",
	                          ClickHouseQuoteIdentifier(gstate.table.table), " DELETE WHERE ",
	                          ClickHouseQuoteIdentifier(gstate.pk_column), " IN (", id_list,
	                          ") SETTINGS mutations_sync = 1");
	try {
		connection.Execute(context, sql);
	} catch (const clickhouse::Error &e) {
		ClickHouseConnection::ThrowError("during DELETE", sql, e);
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType ClickHouseDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                   OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<ClickHouseDeleteGlobalState>();
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(gstate.delete_count));
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
std::string ClickHouseDelete::GetName() const {
	return "CLICKHOUSE_DELETE";
}

InsertionOrderPreservingMap<std::string> ClickHouseDelete::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Table Name"] = table.name.GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &ClickHouseCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalDelete &op, PhysicalOperator &plan) {
	if (op.return_chunk) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURNING clause not supported for deletion from ClickHouse table"));
	}
	auto &ch_table = op.table.Cast<ClickHouseTableEntry>();
	std::string pk_column;
	if (!ch_table.TryGetRowIdColumn(pk_column)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Cannot DELETE from ClickHouse table ", SQLQuotedIdentifier::ToString(ch_table.name),
		                        ": it has no single integer PRIMARY KEY to use as a row identifier"));
	}
	auto &bound_ref = op.expressions[0]->Cast<BoundReferenceExpression>();
	auto &delete_op = planner.Make<ClickHouseDelete>(op, op.table, bound_ref.Index(), std::move(pk_column));
	delete_op.children.push_back(plan);
	return delete_op;
}

} // namespace duckdb
