#include "iresearch/postgres/storage/postgres_delete.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/logical_operator.hpp"

#include "iresearch/postgres/storage/postgres_table_entry.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

PostgresDelete::PostgresDelete(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                               idx_t row_id_index)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(table),
      row_id_index(row_id_index) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
std::string GetDeleteSQL(const PostgresTableEntry &table, const std::string &ctid_list) {
	return absl::StrCat("DELETE FROM ", PostgresUtils::WriteIdentifier(table.ParentSchemaName().GetIdentifierName()),
	                    ".", PostgresUtils::QuotePostgresIdentifier(table.name.GetIdentifierName()),
	                    " WHERE ctid IN (", ctid_list, ")");
}

class PostgresDeleteGlobalState : public GlobalSinkState {
public:
	explicit PostgresDeleteGlobalState(PostgresTableEntry &table) : table(table), delete_count(0) {
	}

	PostgresTableEntry &table;
	std::string ctid_list;
	idx_t delete_count;

	void Flush(ClientContext &context) {
		if (ctid_list.empty()) {
			return;
		}
		auto &transaction = PostgresTransaction::Get(context, table.catalog);
		transaction.Query(GetDeleteSQL(table, ctid_list));
		ctid_list.clear();
	}
};

std::unique_ptr<GlobalSinkState> PostgresDelete::GetGlobalSinkState(ClientContext &context) const {
	auto &postgres_table = table.Cast<PostgresTableEntry>();

	auto &transaction = PostgresTransaction::Get(context, postgres_table.catalog);
	auto result = std::make_unique<PostgresDeleteGlobalState>(postgres_table);
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PostgresDelete::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresDeleteGlobalState>();

	chunk.Flatten();
	auto &row_identifiers = chunk.data[row_id_index];
	auto row_data = FlatVector::GetDataMutable<row_t>(row_identifiers);
	for (idx_t i = 0; i < chunk.size(); i++) {
		// extract the ctid from the row id
		auto row_in_page = row_data[i] & 0xFFFF;
		auto page_index = row_data[i] >> 16;
		absl::StrAppend(&gstate.ctid_list, gstate.ctid_list.empty() ? "'(" : ",'(", page_index, ",", row_in_page,
		                ")'");
		if (gstate.ctid_list.size() > 3000) {
			// avoid making too long SQL statements
			gstate.Flush(context.client);
		}
	}
	gstate.delete_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PostgresDelete::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                          OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresDeleteGlobalState>();
	gstate.Flush(context);
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType PostgresDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &insert_gstate = sink_state->Cast<PostgresDeleteGlobalState>();
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(insert_gstate.delete_count));

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
std::string PostgresDelete::GetName() const {
	return "PG_DELETE";
}

InsertionOrderPreservingMap<std::string> PostgresDelete::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Table Name"] = table.name.GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &PostgresCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                              PhysicalOperator &plan) {
	if (op.return_chunk) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURNING clause not yet supported for deletion of a Postgres table"));
	}
	auto &bound_ref = op.expressions[0]->Cast<BoundReferenceExpression>();
	PostgresCatalog::MaterializePostgresScans(plan);

	auto &delete_op = planner.Make<PostgresDelete>(op, op.table, bound_ref.Index());
	delete_op.children.push_back(plan);
	return delete_op;
}

} // namespace duckdb
