#include "iresearch/catalog/catalog.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/statement/copy_database_statement.hpp"
#include "iresearch/catalog/catalog_entry/list.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/planner/operator/logical_copy_database.hpp"
#include "iresearch/execution/operator/persistent/physical_export.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/planner/operator/logical_set_operation.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/insert_statement.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_expression_get.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> Binder::BindCopyDatabaseSchema(Catalog &from_database,
                                                           const Identifier &target_database_name) {
	auto info = std::make_unique<CopyDatabaseInfo>(target_database_name);
	auto transaction = from_database.GetCatalogTransaction(context);
	auto catalog_entries = PhysicalExport::GetNaiveExportOrder(context, from_database);
	PhysicalExport::OrderEntries(from_database, transaction, catalog_entries);
	irs::containers::NodeHashMap<idx_t, QualifiedName> user_types;
	for (auto &entry : catalog_entries) {
		if (entry.get().type == CatalogType::TYPE_ENTRY && !entry.get().internal) {
			user_types.emplace(entry.get().oid,
			                   QualifiedName::FromCatalogSchema(target_database_name, entry.get().ParentSchemaPath(),
			                                                    entry.get().name));
		}
	}
	for (auto &entry : catalog_entries) {
		if (entry.get().type == CatalogType::JOB_ENTRY || entry.get().type == CatalogType::INDEX_ENTRY) {
			continue;
		}
		auto create_info = entry.get().GetInfo(transaction);
		create_info->permissions = entry.get().permissions;
		if (create_info->type == CatalogType::TABLE_ENTRY) {
			auto &columns = create_info->Cast<CreateTableInfo>().columns;
			for (idx_t i = 0; i < columns.LogicalColumnCount(); i++) {
				auto &column = columns.GetColumnMutable(LogicalIndex(i));
				auto type = column.Type();
				if (PhysicalExport::QualifyUserTypes(type, user_types)) {
					column.SetType(type);
				}
			}
			RerootTableExpressions(context, create_info->Cast<CreateTableInfo>(), from_database.GetName(),
			                       target_database_name);
		} else if (create_info->type == CatalogType::TYPE_ENTRY) {
			auto &type_info = create_info->Cast<CreateTypeInfo>();
			if (auto &domain_info = type_info.domain_info) {
				if (domain_info->base_domain_oid) {
					type_info.type = LogicalType::UNBOUND(std::make_unique<TypeExpression>(
					    user_types.at(domain_info->base_domain_oid), std::vector<std::unique_ptr<ParsedExpression>>()));
				}
				std::erase_if(domain_info->constraints,
				              [](const std::unique_ptr<Constraint> &constraint) { return !constraint->validated; });
				for (auto &constraint : domain_info->constraints) {
					constraint->oid = 0;
				}
			}
			PhysicalExport::QualifyUserTypes(type_info.type, user_types, !type_info.domain_info);
		}
		// re-root the entry (keeping its possibly nested schema path) in the target database
		create_info->SetQualifiedName(create_info->GetQualifiedName().WithCatalog(target_database_name));
		auto on_conflict = create_info->type == CatalogType::SCHEMA_ENTRY ? OnCreateConflict::IGNORE_ON_CONFLICT
		                                                                  : OnCreateConflict::ERROR_ON_CONFLICT;
		// Update all the dependencies of the entry to point to the newly created entries on the target database
		LogicalDependencyList altered_dependencies;
		for (auto &dep : create_info->dependencies.Set()) {
			if (dep.owned_by) {
				continue;
			}
			auto altered_dep = dep;
			if (dep.catalog == from_database.GetName()) {
				altered_dep.catalog = target_database_name;
				altered_dep.oid = 0;
			}
			altered_dependencies.AddDependency(altered_dep);
		}
		create_info->dependencies = altered_dependencies;
		create_info->on_conflict = on_conflict;
		if (create_info->type == CatalogType::SEQUENCE_ENTRY) {
			create_info->Cast<CreateSequenceInfo>().owner_column.SetInvalid();
		}
		info->entries.push_back(std::move(create_info));
	}

	return std::make_unique<LogicalCopyDatabase>(std::move(info));
}

std::unique_ptr<LogicalOperator> Binder::BindCopyDatabaseData(Catalog &source_catalog,
                                                         const Identifier &target_database_name) {
	auto source_schemas = source_catalog.GetSchemas(context);

	ExportEntries entries;
	PhysicalExport::ExtractEntries(context, source_schemas, entries);
	ReorderTableEntries(entries.tables);

	std::vector<std::unique_ptr<LogicalOperator>> insert_nodes;
	for (auto &table_ref : entries.tables) {
		auto &table = table_ref.get().Cast<TableCatalogEntry>();
		// generate the insert statement
		InsertStatement insert_stmt;
		auto &insert_node = *insert_stmt.node;
		// the table can live in a nested schema - carry the full schema path on both sides
		auto source_name = table.GetQualifiedName(table.name);
		insert_node.qualified_name = source_name.WithCatalog(target_database_name);

		auto from_tbl = std::make_unique<BaseTableRef>();
		from_tbl->SetQualifiedName(source_name.WithCatalog(source_catalog.GetName()));

		auto select_node = std::make_unique<SelectNode>();
		auto &select_list = select_node->select_list;
		for (auto &col : table.GetColumns().Physical()) {
			if (col.Generated()) {
				continue;
			}
			select_list.push_back(std::make_unique<ColumnRefExpression>(col.Name(), table.name));
			insert_node.columns.push_back(col.Name());
		}

		select_node->from_table = std::move(from_tbl);

		auto select_stmt = std::make_unique<SelectStatement>();
		select_stmt->node = std::move(select_node);

		insert_node.select_statement = std::move(select_stmt);
		auto bound_insert = Bind(insert_stmt);
		auto insert_plan = std::move(bound_insert.plan);
		insert_nodes.push_back(std::move(insert_plan));
	}
	std::unique_ptr<LogicalOperator> result;
	if (insert_nodes.empty()) {
		std::vector<LogicalType> result_types;
		result_types.push_back(LogicalType::BIGINT);
		std::vector<std::unique_ptr<Expression>> expression_list;
		expression_list.push_back(std::make_unique<BoundConstantExpression>(Value::BIGINT(0)));
		std::vector<std::vector<std::unique_ptr<Expression>>> expressions;
		expressions.push_back(std::move(expression_list));
		result = std::make_unique<LogicalExpressionGet>(GenerateTableIndex(), std::move(result_types), std::move(expressions));
		result->children.push_back(std::make_unique<LogicalDummyScan>(GenerateTableIndex()));
	} else {
		// use UNION ALL to combine the individual copy statements into a single node
		result = UnionOperators(std::move(insert_nodes));
	}
	return result;
}

BoundStatement Binder::Bind(CopyDatabaseStatement &stmt) {
	Check<StatementRule::CopyDatabase>(CheckAs()).Require();
	if (stmt.copy_type == CopyDatabaseType::COPY_SCHEMA_AND_DATA) {
		throw BinderException(
		    "COPY FROM DATABASE without (SCHEMA) or (DATA) runs as two statements and cannot be explained");
	}
	BoundStatement result;

	std::unique_ptr<LogicalOperator> plan;
	auto &source_catalog = Catalog::GetCatalog(context, stmt.from_database);
	auto &target_catalog = Catalog::GetCatalog(context, stmt.to_database);
	if (&source_catalog == &target_catalog) {
		throw BinderException("Cannot copy from %s to %s - FROM and TO databases are the same", stmt.from_database,
		                      stmt.to_database);
	}
	if (stmt.copy_type == CopyDatabaseType::COPY_SCHEMA) {
		result.types = {LogicalType::BOOLEAN};
		result.names = {"Success"};

		plan = BindCopyDatabaseSchema(source_catalog, target_catalog.GetName());
	} else {
		result.types = {LogicalType::BIGINT};
		result.names = {"Count"};

		plan = BindCopyDatabaseData(source_catalog, target_catalog.GetName());
	}

	result.plan = std::move(plan);

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;

	DatabaseModificationType modification;
	modification |= DatabaseModificationType::INSERT_DATA;
	modification |= DatabaseModificationType::CREATE_CATALOG_ENTRY;
	properties.RegisterDBModify(target_catalog, context, modification);
	return result;
}

} // namespace duckdb
