#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/postgres/storage/postgres_index.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/planner/operator/logical_extension_operator.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/planner/operator/logical_create_index.hpp"
#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/planner/expression_binder/index_binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PostgresCreateIndex::PostgresCreateIndex(PhysicalPlan &physical_plan, std::unique_ptr<CreateIndexInfo> info,
                                         TableCatalogEntry &table)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, 1), info(std::move(info)),
      table(table) {
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PostgresCreateIndex::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                      OperatorSourceInput &input) const {
	auto &catalog = table.catalog;
	auto transaction = catalog.GetCatalogTransaction(context.client);
	auto &schema = table.ParentSchema(transaction);
	auto existing = schema.GetEntry(transaction, CatalogType::INDEX_ENTRY, info->GetIndexName());
	if (existing) {
		switch (info->on_conflict) {
		case OnCreateConflict::IGNORE_ON_CONFLICT:
			return SourceResultType::FINISHED;
		case OnCreateConflict::ERROR_ON_CONFLICT:
			throw BinderException("Index with name %s already exists in schema %s", info->GetIndexName(),
			                      table.ParentSchemaName());
		case OnCreateConflict::REPLACE_ON_CONFLICT: {
			DropInfo drop_info;
			drop_info.type = CatalogType::INDEX_ENTRY;
			drop_info.SetQualifiedName(QualifiedName(drop_info.GetQualifiedName().Catalog(),
			                                         info->GetQualifiedName().Schema(),
			                                         drop_info.GetQualifiedName().Name()));
			drop_info.SetName(info->GetIndexName());
			schema.DropEntry(context.client, drop_info);
			break;
		}
		default:
			throw InternalException("Unsupported on create conflict");
		}
	}
	schema.CreateIndex(transaction, *info, table);

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Logical Operator
//===--------------------------------------------------------------------===//
class LogicalPostgresCreateIndex : public LogicalExtensionOperator {
public:
	LogicalPostgresCreateIndex(std::unique_ptr<CreateIndexInfo> info_p, TableCatalogEntry &table)
	    : info(std::move(info_p)), table(table) {
	}

	std::unique_ptr<CreateIndexInfo> info;
	TableCatalogEntry &table;

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		return planner.Make<PostgresCreateIndex>(std::move(info), table);
	}

	void Serialize(Serializer &serializer) const override {
		throw NotImplementedException("Cannot serialize Postgres Create index");
	}

	void ResolveTypes() override {
		types = {LogicalType::BIGINT};
	}
};

std::unique_ptr<LogicalOperator> PostgresCatalog::BindCreateIndex(Binder &binder, CreateStatement &stmt,
                                                             TableCatalogEntry &table_entry,
                                                             std::unique_ptr<LogicalOperator> plan) {
	// FIXME: this is a work-around for the CreateIndexInfo we are getting here not being fully bound
	// this needs to be fixed upstream (eventually)
	auto create_index_info = irs::utils::downCast<CreateIndexInfo>(std::move(stmt.info));
	IndexBinder index_binder(binder, binder.context);

	// Bind the index expressions.
	std::vector<std::unique_ptr<Expression>> expressions;
	expressions.reserve(create_index_info->expressions.size());
	for (auto &expr : create_index_info->expressions) {
		expressions.push_back(index_binder.Bind(expr));
	}

	for (auto &expr : create_index_info->parsed_expressions) {
		ExpressionBinder::QualifyColumnNames(binder, expr);
	}
	if (create_index_info->where_clause) {
		ExpressionBinder::QualifyColumnNames(binder, create_index_info->where_clause);
	}

	auto &get = plan->Cast<LogicalGet>();
	index_binder.InitCreateIndexInfo(get, *create_index_info);

	return std::make_unique<LogicalPostgresCreateIndex>(std::move(create_index_info), table_entry);
}

} // namespace duckdb
