#include "iresearch/clickhouse/storage/clickhouse_insert.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/clickhouse/storage/clickhouse_catalog.hpp"
#include "iresearch/clickhouse/storage/clickhouse_transaction.hpp"
#include "iresearch/clickhouse/storage/clickhouse_table_entry.hpp"
#include "iresearch/clickhouse/storage/clickhouse_schema_entry.hpp"
#include "iresearch/clickhouse/clickhouse_connection.hpp"
#include "iresearch/clickhouse/clickhouse_types.hpp"

#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"

#include <clickhouse/client.h>
#include <clickhouse/block.h>
#include <clickhouse/exceptions.h>

namespace duckdb {

ClickHouseInsert::ClickHouseInsert(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(&table), schema(nullptr) {
}

ClickHouseInsert::ClickHouseInsert(PhysicalPlan &physical_plan, LogicalOperator &op, SchemaCatalogEntry &schema,
                                   std::unique_ptr<BoundCreateTableInfo> info)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(nullptr), schema(&schema),
      info(std::move(info)) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class ClickHouseInsertGlobalState : public GlobalSinkState {
public:
	explicit ClickHouseInsertGlobalState(ClickHouseTableEntry &table) : table(table), insert_count(0) {
	}

	ClickHouseTableEntry &table;
	idx_t insert_count;
	std::string qualified_table;
	std::vector<std::string> column_names;
	std::vector<std::string> column_types;
	//! The connector's DuckDB-side mapping of column_types; Sink casts incoming
	//! chunks to these before the byte-level append (see the CTAS note there).
	std::vector<LogicalType> expected_types;
};

std::unique_ptr<GlobalSinkState> ClickHouseInsert::GetGlobalSinkState(ClientContext &context) const {
	optional_ptr<ClickHouseTableEntry> insert_table;
	if (!table) {
		auto &schema_ref = *schema.get_mutable();
		insert_table =
		    &schema_ref.CreateTable(schema_ref.GetCatalogTransaction(context), *info)->Cast<ClickHouseTableEntry>();
	} else {
		insert_table = &table.get_mutable()->Cast<ClickHouseTableEntry>();
	}
	auto result = std::make_unique<ClickHouseInsertGlobalState>(*insert_table);
	result->qualified_table = absl::StrCat(ClickHouseQuoteIdentifier(insert_table->database), ".",
	                                       ClickHouseQuoteIdentifier(insert_table->table));

	auto &columns = insert_table->GetColumns();
	for (idx_t col_index = 0; col_index < columns.LogicalColumnCount(); col_index++) {
		result->column_names.push_back(columns.GetColumn(LogicalIndex(col_index)).GetName().GetIdentifierName());
		if (col_index >= insert_table->clickhouse_types.size()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("ClickHouse INSERT: column index out of range for type metadata"));
		}
		result->column_types.push_back(insert_table->clickhouse_types[col_index]);
		result->expected_types.push_back(ClickHouseTypeStringToLogicalType(insert_table->clickhouse_types[col_index]));
	}
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType ClickHouseInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<ClickHouseInsertGlobalState>();
	if (chunk.size() == 0) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	auto &transaction = ClickHouseTransaction::Get(context.client, gstate.table.catalog);
	auto &connection = transaction.GetConnection();

	// A CTAS plan delivers the SELECT's own vector types (no binder cast is
	// inserted, unlike INSERT INTO): an ENUM source arrives as dictionary codes
	// and a TIMESTAMP_S/_MS/_NS source as non-microsecond epochs, which the
	// byte-level append below would misread. Cast to the connector's mapped
	// types first; the aligned case costs nothing.
	DataChunk cast_chunk;
	DataChunk *write_chunk = &chunk;
	if (chunk.GetTypes() != gstate.expected_types) {
		cast_chunk.Initialize(context.client, gstate.expected_types);
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			VectorOperations::Cast(context.client, chunk.data[c], cast_chunk.data[c], chunk.size());
		}
		cast_chunk.SetCardinalityUnsafe(chunk.size());
		write_chunk = &cast_chunk;
	}

	clickhouse::Block block;
	for (idx_t c = 0; c < gstate.column_names.size(); c++) {
		auto col = ClickHouseColumnFromVector(gstate.column_types[c], write_chunk->data[c], write_chunk->size());
		block.AppendColumn(gstate.column_names[c], col);
	}
	block.RefreshRowCount();

	try {
		connection.Insert(context.client, gstate.qualified_table, block);
	} catch (const clickhouse::Error &e) {
		throw IOException("ClickHouse error during INSERT into %s: %s", gstate.qualified_table, e.what());
	}
	gstate.insert_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType ClickHouseInsert::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                            OperatorSinkFinalizeInput &input) const {
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType ClickHouseInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                   OperatorSourceInput &input) const {
	auto &insert_gstate = sink_state->Cast<ClickHouseInsertGlobalState>();
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(insert_gstate.insert_count));
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
std::string ClickHouseInsert::GetName() const {
	return table ? "CLICKHOUSE_INSERT" : "CLICKHOUSE_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<std::string> ClickHouseInsert::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Table Name"] = table ? table->name.GetIdentifierName() : info->Base().GetTableName().GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &ClickHouseCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalInsert &op, optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("RETURNING clause not supported for insertion into ClickHouse table"));
	}
	D_ASSERT(plan);
	auto &insert = planner.Make<ClickHouseInsert>(op, op.table);
	insert.children.push_back(*plan);
	return insert;
}

PhysicalOperator &ClickHouseCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                       LogicalCreateTable &op, PhysicalOperator &plan) {
	auto &insert = planner.Make<ClickHouseInsert>(op, op.schema, std::move(op.info));
	insert.children.push_back(plan);
	return insert;
}

} // namespace duckdb
