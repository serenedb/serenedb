#include "iresearch/postgres/storage/postgres_insert.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/pg/serialize.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/planner/operator/logical_insert.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/postgres/storage/postgres_table_entry.hpp"
#include "iresearch/planner/parsed_data/bound_create_table_info.hpp"
#include "iresearch/execution/operator/projection/physical_projection.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"

namespace duckdb {

PostgresInsert::PostgresInsert(PhysicalPlan &physical_plan, PostgresCatalog &pg_catalog, ClientContext &context,
                               LogicalOperator &op, TableCatalogEntry &table)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(&table), schema(nullptr),
      use_plain_inserts(UsePlainInserts(pg_catalog, context)) {
}

PostgresInsert::PostgresInsert(PhysicalPlan &physical_plan, PostgresCatalog &pg_catalog, ClientContext &context,
                               LogicalOperator &op, SchemaCatalogEntry &schema, std::unique_ptr<BoundCreateTableInfo> info)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(nullptr), schema(&schema),
      info(std::move(info)), use_plain_inserts(UsePlainInserts(pg_catalog, context)) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class PostgresInsertCopyGlobalState : public GlobalSinkState {
public:
	PostgresInsertCopyGlobalState(PostgresTableEntry &table, PostgresCopyFormat format,
	                              std::span<const PhysicalIndex> target_columns)
	    : table(table), insert_count(0), format(format) {
		copy_state.remote_types = table.GetRemoteTypes(target_columns);
	}

	PostgresTableEntry &table;
	PostgresCopyState copy_state;
	idx_t insert_count;
	PostgresCopyFormat format;
	bool copy_is_active = false;

	void FinishCopyTo(PostgresConnection &connection) {
		if (!copy_is_active) {
			return;
		}
		connection.FinishCopyTo(copy_state);
		copy_is_active = false;
	}
};

class PostgresInsertPlainGlobalState : public GlobalSinkState {
public:
	explicit PostgresInsertPlainGlobalState(PostgresTableEntry &table) : table(table), insert_count(0) {
	}

	PostgresTableEntry &table;
	idx_t insert_count;
	std::string base_insert_query;
	std::unique_ptr<irs::pg::SerializationContext> serialization;
	std::unique_ptr<irs::pg::ChunkSerializer> serializer;
	message::Buffer values {1 << 16, 1 << 24};
	size_t flushed = 0;

	size_t Pending() const {
		return values.TotalCommitted() - flushed;
	}

	void Flush(ClientContext &context, PostgresConnection &connection) {
		std::string query = base_insert_query;
		query.reserve(query.size() + Pending());
		for (const auto piece : values.Written()) {
			query.append(reinterpret_cast<const char *>(piece.data()), piece.size());
		}
		query.pop_back();
		flushed = values.TotalCommitted();
		values.Clear();
		connection.Execute(context, query);
	}
};

static std::string InsertTarget(const PostgresTableEntry &table, std::span<const PhysicalIndex> columns) {
	auto target = absl::StrCat(PostgresUtils::WriteIdentifier(table.ParentSchemaName().GetIdentifierName()), ".",
	                           PostgresUtils::WriteIdentifier(table.name.GetIdentifierName()));
	if (!columns.empty() && columns.size() != table.GetColumns().LogicalColumnCount()) {
		for (idx_t i = 0; i < columns.size(); ++i) {
			absl::StrAppend(&target, i ? ", " : " (", PostgresUtils::WriteIdentifier(table.GetPostgresName(columns[i])));
		}
		target.push_back(')');
	}
	return target;
}

std::unique_ptr<GlobalSinkState> PostgresInsert::GetGlobalSinkState(ClientContext &context) const {
	PostgresTableEntry *insert_table;
	if (!table) {
		auto &schema_ref = *schema.get_mutable();
		insert_table =
		    &schema_ref.CreateTable(schema_ref.GetCatalogTransaction(context), *info)->Cast<PostgresTableEntry>();
	} else {
		insert_table = &table.get_mutable()->Cast<PostgresTableEntry>();
	}
	if (!use_plain_inserts) {
		PostgresTransaction::Get(context, insert_table->catalog).GetConnection();
		return std::make_unique<PostgresInsertCopyGlobalState>(*insert_table, insert_table->GetCopyFormat(context),
		                                                       target_columns);
	}
	auto result = std::make_unique<PostgresInsertPlainGlobalState>(*insert_table);
	result->base_insert_query = absl::StrCat("INSERT INTO ", InsertTarget(*insert_table, target_columns),
	                                         default_values ? " DEFAULT VALUES" : " VALUES ");
	return result;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PostgresInsert::SinkCopy(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresInsertCopyGlobalState>();
	auto &transaction = PostgresTransaction::Get(context.client, gstate.table.catalog);
	auto &connection = transaction.GetConnection();
	if (!gstate.copy_is_active) {
		// copy hasn't started yet
		connection.BeginCopyTo(context.client, gstate.copy_state, gstate.format, InsertTarget(gstate.table, target_columns));
		gstate.copy_is_active = true;
	}
	connection.CopyChunk(context.client, gstate.copy_state, chunk);
	gstate.insert_count += chunk.size();
	if (!keep_copy_alive) {
		// if we are can't keep the copy alive we need to restart the copy during every sink
		gstate.FinishCopyTo(connection);
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkResultType PostgresInsert::SinkPlain(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	static constexpr const idx_t INSERT_FLUSH_SIZE = 8000;

	auto &gstate = input.global_state.Cast<PostgresInsertPlainGlobalState>();
	if (default_values) {
		auto &connection = PostgresTransaction::Get(context.client, gstate.table.catalog).GetConnection();
		for (idx_t i = 0; i < chunk.size(); ++i) {
			connection.Execute(context.client, gstate.base_insert_query);
		}
		gstate.insert_count += chunk.size();
		return SinkResultType::NEED_MORE_INPUT;
	}
	if (!gstate.serializer) {
		gstate.serialization = std::make_unique<irs::pg::SerializationContext>();
		irs::pg::FillContext(context.client, *gstate.serialization);
		irs::pg::SetCopyCsv(*gstate.serialization, ',', '\'', '\'', "NULL", "", false);
		const std::vector<irs::pg::VarFormat> formats(chunk.ColumnCount(), irs::pg::VarFormat::CopyCsvQuoted);
		gstate.serializer =
		    std::make_unique<irs::pg::ChunkSerializer>(chunk.GetTypes(), formats, *gstate.serialization);
	}
	gstate.serializer->Write(gstate.values, *gstate.serialization, chunk, 0, chunk.size(),
	                         {.delimited = true, .before = "(", .after = "),"});
	gstate.insert_count += chunk.size();
	if (gstate.Pending() >= INSERT_FLUSH_SIZE) {
		auto &transaction = PostgresTransaction::Get(context.client, gstate.table.catalog);
		gstate.Flush(context.client, transaction.GetConnection());
	}
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PostgresInsert::FinalizeCopy(Pipeline &pipeline, Event &event, ClientContext &context,
                                              OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresInsertCopyGlobalState>();
	auto &transaction = PostgresTransaction::Get(context, gstate.table.catalog);
	auto &connection = transaction.GetConnection();
	gstate.FinishCopyTo(connection);
	// update the approx_num_pages - approximately 8 bytes per column per row
	idx_t bytes_per_page = 8192;
	idx_t bytes_per_row = gstate.table.GetColumns().LogicalColumnCount() * 8;
	idx_t rows_per_page = std::max<idx_t>(1, bytes_per_page / bytes_per_row);
	gstate.table.approx_num_pages.fetch_add(gstate.insert_count / rows_per_page, std::memory_order_acq_rel);
	return SinkFinalizeType::READY;
}

SinkFinalizeType PostgresInsert::FinalizePlain(Pipeline &pipeline, Event &event, ClientContext &context,
                                               OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresInsertPlainGlobalState>();
	if (gstate.Pending() != 0) {
		auto &transaction = PostgresTransaction::Get(context, gstate.table.catalog);
		gstate.Flush(context, transaction.GetConnection());
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType PostgresInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	idx_t insert_count = 0;
	if (use_plain_inserts) {
		auto &insert_gstate = sink_state->Cast<PostgresInsertPlainGlobalState>();
		insert_count = insert_gstate.insert_count;
	} else {
		auto &insert_gstate = sink_state->Cast<PostgresInsertCopyGlobalState>();
		insert_count = insert_gstate.insert_count;
	}
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(insert_count));

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
std::string PostgresInsert::GetName() const {
	return table ? "PG_INSERT" : "PG_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<std::string> PostgresInsert::ParamsToString() const {
	InsertionOrderPreservingMap<std::string> result;
	result["Table Name"] = table ? table->name.GetIdentifierName() : info->Base().GetTableName().GetIdentifierName();
	return result;
}

void PostgresInsert::OmitDefaults(std::span<const std::unique_ptr<Expression>> values) {
	target_columns.clear();
	target_columns.reserve(values.size());
	for (idx_t i = 0; i < values.size(); ++i) {
		if (values[i]->GetExpressionClass() != ExpressionClass::BOUND_DEFAULT) {
			target_columns.emplace_back(i);
		}
	}
	if (target_columns.empty()) {
		default_values = true;
		use_plain_inserts = true;
	}
}

bool PostgresInsert::UsePlainInserts(PostgresCatalog &pg_catalog, ClientContext &context) {
	bool use_text_proto_user_option = false;
	Value value;
	if (context.TryGetCurrentSetting("pg_use_text_protocol", value) && !value.IsNull()) {
		use_text_proto_user_option = BooleanValue::Get(value);
	}
	return pg_catalog.UseTextProtocol(use_text_proto_user_option);
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &AddCastToPostgresTypes(ClientContext &context, PhysicalPlanGenerator &planner,
                                         PhysicalOperator &plan) {
	// check if we need to cast anything
	bool require_cast = false;
	auto &child_types = plan.GetTypes();
	for (auto &type : child_types) {
		auto postgres_type = PostgresUtils::ToPostgresType(type);
		if (postgres_type != type) {
			require_cast = true;
			break;
		}
	}
	if (!require_cast) {
		return plan;
	}

	std::vector<LogicalType> postgres_types;
	std::vector<std::unique_ptr<Expression>> select_list;
	postgres_types.reserve(child_types.size());
	select_list.reserve(child_types.size());
	for (idx_t i = 0; i < child_types.size(); i++) {
		auto &type = child_types[i];
		std::unique_ptr<Expression> expr;
		expr = std::make_unique<BoundReferenceExpression>(type, i);

		auto postgres_type = PostgresUtils::ToPostgresType(type);
		if (postgres_type != type) {
			// add a cast
			expr = BoundCastExpression::AddCastToType(context, std::move(expr), postgres_type);
		}
		postgres_types.push_back(std::move(postgres_type));
		select_list.push_back(std::move(expr));
	}

	// we need to cast: add casts
	auto &proj =
	    planner.Make<PhysicalProjection>(std::move(postgres_types), std::move(select_list), plan.estimated_cardinality);
	proj.children.push_back(plan);
	return proj;
}

bool PostgresCatalog::IsPostgresScan(const std::string &name) {
	return name == "postgres_scan" || name == "postgres_scan_pushdown" || name == "postgres_query";
}

void PostgresCatalog::MaterializePostgresScans(PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		auto &table_scan = op.Cast<PhysicalTableScan>();
		if (PostgresCatalog::IsPostgresScan(table_scan.function.GetName().GetIdentifierName())) {
			auto &bind_data = table_scan.bind_data->Cast<PostgresBindData>();
			bind_data.requires_materialization = true;
			bind_data.max_threads = 1;
			bind_data.can_use_main_thread = true;
			bind_data.emit_ctid = true;
		}
	}
	for (auto &child : op.children) {
		MaterializePostgresScans(child);
	}
}

PhysicalOperator &PostgresCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                              optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into Postgres table");
	}

	D_ASSERT(plan);
	MaterializePostgresScans(*plan);

	auto &insert = planner.Make<PostgresInsert>(*this, context, op, op.table).Cast<PostgresInsert>();
	insert.OmitDefaults(op.bound_defaults);
	if (insert.default_values || insert.target_columns.size() == op.bound_defaults.size()) {
		insert.children.push_back(*plan);
		return insert;
	}
	std::vector<LogicalType> types;
	std::vector<std::unique_ptr<Expression>> expressions;
	types.reserve(insert.target_columns.size());
	expressions.reserve(insert.target_columns.size());
	for (auto column : insert.target_columns) {
		types.push_back(plan->GetTypes()[column.index]);
		expressions.push_back(std::make_unique<BoundReferenceExpression>(types.back(), column.index));
	}
	auto &projection =
	    planner.Make<PhysicalProjection>(std::move(types), std::move(expressions), plan->estimated_cardinality);
	projection.children.push_back(*plan);
	insert.children.push_back(projection);
	return insert;
}

PhysicalOperator &PostgresCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                     LogicalCreateTable &op, PhysicalOperator &plan) {
	auto &inner_plan = AddCastToPostgresTypes(context, planner, plan);
	MaterializePostgresScans(inner_plan);

	auto &insert = planner.Make<PostgresInsert>(*this, context, op, op.schema, std::move(op.info));
	insert.children.push_back(inner_plan);
	return insert;
}

} // namespace duckdb
