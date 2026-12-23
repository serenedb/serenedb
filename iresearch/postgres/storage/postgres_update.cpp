#include "iresearch/postgres/storage/postgres_update.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/logical_operator.hpp"

#include "iresearch/postgres/storage/postgres_table_entry.hpp"
#include "iresearch/planner/operator/logical_update.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/common/types/uuid.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

PostgresUpdate::PostgresUpdate(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                               std::vector<PhysicalIndex> columns_p, std::vector<std::unique_ptr<Expression>> expressions_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(table) {
	for (idx_t i = 0; i < columns_p.size(); i++) {
		if (expressions_p[i]->GetExpressionType() == ExpressionType::VALUE_DEFAULT) {
			default_columns.push_back(columns_p[i]);
			continue;
		}
		columns.push_back(columns_p[i]);
		expressions.push_back(std::move(expressions_p[i]));
	}
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class PostgresUpdateGlobalState : public GlobalSinkState {
public:
	explicit PostgresUpdateGlobalState(PostgresTableEntry &table) : table(table), update_count(0) {
	}

	PostgresTableEntry &table;
	PostgresCopyState copy_state;
	DataChunk insert_chunk;
	std::string update_sql;
	std::string update_table_name;
	idx_t update_count;
	bool copy_is_active = false;

	void FinishCopyTo(PostgresConnection &connection) {
		if (!copy_is_active) {
			return;
		}
		connection.FinishCopyTo(copy_state);
		copy_is_active = false;
	}
};

std::string CreateUpdateTable(const std::string &name, PostgresTableEntry &table, const std::vector<PhysicalIndex> &index) {
	const auto columns = absl::StrJoin(index, "", [&](std::string *out, const PhysicalIndex &column) {
		auto &column_name = table.postgres_names[column.index];
		auto &col = table.GetColumn(LogicalIndex(column.index));
		absl::StrAppend(out, PostgresUtils::WriteIdentifier(column_name), " ", PostgresUtils::TypeToString(col.Type()),
		                ", ");
	});
	return absl::StrCat("CREATE LOCAL TEMPORARY TABLE ", PostgresUtils::QuotePostgresIdentifier(name), "(", columns,
	                    "__page_id_string VARCHAR) ON COMMIT DROP;");
}

std::string GetUpdateSQL(const std::string &name, PostgresTableEntry &table, const std::vector<PhysicalIndex> &index,
                         const std::vector<PhysicalIndex> &defaults) {
	const auto quoted_name = PostgresUtils::WriteIdentifier(name);
	const auto assignments = absl::StrJoin(index, ", ", [&](std::string *out, const PhysicalIndex &column) {
		const auto quoted_column = PostgresUtils::WriteIdentifier(table.postgres_names[column.index]);
		absl::StrAppend(out, quoted_column, " = ", quoted_name, ".", quoted_column);
	});
	const auto default_assignments = absl::StrJoin(defaults, ", ", [&](std::string *out, const PhysicalIndex &column) {
		absl::StrAppend(out, PostgresUtils::WriteIdentifier(table.postgres_names[column.index]), " = DEFAULT");
	});
	return absl::StrCat("UPDATE ", PostgresUtils::WriteIdentifier(table.ParentSchemaName().GetIdentifierName()), ".",
	                    PostgresUtils::WriteIdentifier(table.name.GetIdentifierName()), " SET ", assignments,
	                    index.empty() || defaults.empty() ? "" : ", ", default_assignments, " FROM ",
	                    PostgresUtils::QuotePostgresIdentifier(name), " WHERE ",
	                    PostgresUtils::WriteIdentifier(table.name.GetIdentifierName()), ".ctid=__page_id_string::TID");
}

std::unique_ptr<GlobalSinkState> PostgresUpdate::GetGlobalSinkState(ClientContext &context) const {
	auto &postgres_table = table.Cast<PostgresTableEntry>();

	auto &transaction = PostgresTransaction::Get(context, postgres_table.catalog);
	auto result = std::make_unique<PostgresUpdateGlobalState>(postgres_table);
	auto &connection = transaction.GetConnection();
	// create a temporary table to stream the update data into
	result->update_table_name = absl::StrCat("update_data_", UUID::ToString(UUID::GenerateRandomUUID()));
	connection.Execute(context, CreateUpdateTable(result->update_table_name, postgres_table, columns));
	if (!columns.empty()) {
		result->copy_state.select = postgres_table.SelectColumns(columns);
	}
	// generate the final UPDATE sql
	result->update_sql = GetUpdateSQL(result->update_table_name, postgres_table, columns, default_columns);
	// initialize the insertion chunk
	std::vector<LogicalType> insert_types;
	insert_types.reserve(columns.size());
	for (idx_t i = 0; i < columns.size(); i++) {
		auto &col = table.GetColumn(LogicalIndex(columns[i].index));
		insert_types.push_back(col.GetType());
	}
	insert_types.push_back(LogicalType::VARCHAR);
	result->insert_chunk.Initialize(context, insert_types);
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PostgresUpdate::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresUpdateGlobalState>();

	chunk.Flatten();
	// reference the data columns directly
	for (idx_t i = 0; i < expressions.size(); i++) {
		D_ASSERT(expressions[i]->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &binding = expressions[i]->Cast<BoundReferenceExpression>();
		gstate.insert_chunk.data[i].Reference(chunk.data[binding.Index()]);
	}
	// convert our row ids back into ctids
	auto &row_identifiers = chunk.data[chunk.ColumnCount() - 1];
	auto &ctid_vector = gstate.insert_chunk.data[gstate.insert_chunk.ColumnCount() - 1];
	auto row_data = FlatVector::GetDataMutable<row_t>(row_identifiers);
	auto varchar_data = FlatVector::GetDataMutable<string_t>(ctid_vector);

	std::string ctid_string;
	for (idx_t r = 0; r < chunk.size(); r++) {
		// extract the ctid from the row id
		auto row_in_page = row_data[r] & 0xFFFF;
		auto page_index = row_data[r] >> 16;

		ctid_string.clear();
		absl::StrAppend(&ctid_string, "'(", page_index, ",", row_in_page, ")'");
		varchar_data[r] = StringVector::AddString(ctid_vector, ctid_string);
	}
	gstate.insert_chunk.SetChildCardinality(chunk.size());

	auto &transaction = PostgresTransaction::Get(context.client, gstate.table.catalog);
	auto &connection = transaction.GetConnection();
	if (!gstate.copy_is_active) {
		// begin the COPY TO
		connection.BeginCopyTo(context.client, gstate.copy_state, PostgresCopyFormat::TEXT,
		                       PostgresUtils::WriteIdentifier(gstate.update_table_name));
		gstate.copy_is_active = true;
		gstate.table.CheckColumns(context.client, gstate.copy_state.described, columns);
	}
	connection.CopyChunk(context.client, gstate.copy_state, gstate.insert_chunk);
	if (!keep_copy_alive) {
		gstate.FinishCopyTo(connection);
	}
	gstate.update_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PostgresUpdate::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                          OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresUpdateGlobalState>();
	auto &transaction = PostgresTransaction::Get(context, gstate.table.catalog);
	auto &connection = transaction.GetConnection();
	gstate.FinishCopyTo(connection);
	// merge the update_info table into the actual table (i.e. perform the actual update)
	connection.Execute(context, gstate.update_sql);
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType PostgresUpdate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &insert_gstate = sink_state->Cast<PostgresUpdateGlobalState>();
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(insert_gstate.update_count));

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
std::string PostgresUpdate::GetName() const {
	return "PG_UPDATE";
}

InsertionOrderPreservingMap<std::string> PostgresUpdate::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Table Name"] = table.name.GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &PostgresCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                              PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for updates of a Postgres table");
	}

	PostgresCatalog::MaterializePostgresScans(plan);
	auto &update = planner.Make<PostgresUpdate>(op, op.table, std::move(op.columns), std::move(op.expressions));
	update.children.push_back(plan);
	return update;
}

} // namespace duckdb
