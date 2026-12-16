#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/statement/reindex_statement.hpp"
#include "iresearch/parser/statement/vacuum_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_reindex.hpp"
#include "iresearch/planner/operator/logical_vacuum.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

void Binder::BindVacuumTable(LogicalVacuum &vacuum) {
	auto &info = vacuum.GetInfo();
	if (!info.has_table) {
		return;
	}

	auto bound_table = BindTarget(*info.ref, TableRefUse::UTILITY_TARGET);
	if (bound_table.plan->type != LogicalOperatorType::LOGICAL_GET) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Can only vacuum or analyze base tables"));
	}
	auto &get = bound_table.plan->Cast<LogicalGet>();
	auto table_ptr = get.GetTable();
	if (!table_ptr) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE), ERR_MSG("Can only vacuum or analyze base tables"));
	}
	auto &table = *table_ptr;
	auto &base_ref = info.ref->Cast<BaseTableRef>();
	if (!Check<AclMode::Maintain>(context, CheckAs(), table)) {
		context.WarnUser(absl::StrCat("permission denied to ", info.options.vacuum ? "vacuum" : "analyze", " \"",
		                              base_ref.Table().GetIdentifierName(), "\", skipping it"));
		info.has_table = false;
		info.columns.clear();
		return;
	}

	// Bind columns against the name the table ref was bound under, not the
	// catalog entry's name: for facade tables the resolved entry is the hidden
	// store table (a different, qualified name), so table.name would not match
	// the binding alias.
	auto &binding_name = info.ref->alias.empty() ? base_ref.Table() : info.ref->alias;

	auto &columns = info.columns;
	if (columns.empty()) {
		// Empty means ALL columns should be vacuumed/analyzed
		for (auto &col : table.GetColumns().Physical()) {
			columns.emplace_back(col.GetName());
		}
	}

	identifier_set_t column_name_set;
	std::vector<Identifier> non_generated_column_names;
	for (auto &col_name : columns) {
		if (column_name_set.count(col_name) > 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
			                ERR_MSG("cannot vacuum or analyze the same column twice, i.e., there is a duplicate entry in "
			                        "the list of column names"));
		}
		column_name_set.insert(col_name);
		if (!table.ColumnExists(col_name)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Column with name ", SQLQuotedIdentifier::ToString(col_name), " does not exist"));
		}
		auto &col = table.GetColumn(col_name);
		// ignore generated column
		if (col.Generated()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("cannot vacuum or analyze generated column ",
			                        SQLQuotedIdentifier::ToString(col.GetName()),
			                        " - specify non-generated columns to vacuum or analyze"));
		}
		non_generated_column_names.emplace_back(col_name);
		ColumnRefExpression colref(col_name, binding_name);
		auto result = bind_context.BindColumn(colref, 0);
		if (result.HasError()) {
			result.error.Throw();
		}
	}
	info.columns = non_generated_column_names;
}

static Catalog &VacuumDatabase(ClientContext &context, CatalogEntryRetriever &retriever, const Identifier &name) {
	auto found = Catalog::GetCatalogEntry(context, name);
	if (!found || !retriever.Shows(found->GetAttached())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_DATABASE),
		                ERR_MSG("database \"", name.GetIdentifierName(), "\" does not exist"));
	}
	return *found;
}

BoundStatement Binder::BindVacuumMaintenance(VacuumStatement &stmt) {
	auto &info = *stmt.info;
	auto &options = info.options;
	const auto option = VacuumMaintenanceOption(options.maintenance, options.scope);
	optional_ptr<Catalog> catalog;
	optional_ptr<CatalogEntry> target;
	if (options.scope == VacuumScope::ALL) {
		if (info.ref) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("VACUUM (", option, ") does not take an argument"));
		}
	} else {
		if (!info.ref) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("VACUUM (", option, ") requires an object name"));
		}
		auto name = info.ref->Cast<BaseTableRef>().GetQualifiedName();
		auto &path = name.Path();
		switch (options.scope) {
		case VacuumScope::DATABASE:
			if (path.size() != 1) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("VACUUM (", absl::AsciiStrToUpper(option), ") expects a single database name"));
			}
			catalog = VacuumDatabase(context, entry_retriever, path[0]);
			break;
		case VacuumScope::SCHEMA: {
			if (path.size() > 2) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
				                ERR_MSG("VACUUM (", absl::AsciiStrToUpper(option), ") expects [<database>.]<schema>"));
			}
			const auto database = path.size() == 2 ? path[0] : DatabaseManager::GetDefaultDatabase(context);
			catalog = VacuumDatabase(context, entry_retriever, database);
			auto schema = entry_retriever.GetSchema(
			    AclMode::NoRights,
			    EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(catalog->GetName(), Identifier(), name.Name())),
			    OnEntryNotFound::RETURN_NULL);
			if (!schema) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
				                ERR_MSG("schema \"", name.Name().GetIdentifierName(), "\" does not exist"));
			}
			target = schema.get();
			break;
		}
		case VacuumScope::TABLE:
		case VacuumScope::INDEX: {
			const bool table = options.scope == VacuumScope::TABLE;
			const auto type = table ? CatalogType::TABLE_ENTRY : CatalogType::INDEX_ENTRY;
			BindSchemaOrCatalog(entry_retriever, name);
			auto entry =
			    entry_retriever.GetEntry(AclMode::NoRights, EntryLookupInfo(type, name), OnEntryNotFound::RETURN_NULL);
			const auto database = !name.Catalog().empty() ? name.Catalog()
			                      : entry                 ? entry->ParentCatalog().GetName()
			                                              : DatabaseManager::GetDefaultDatabase(context);
			catalog = VacuumDatabase(context, entry_retriever, database);
			if (!entry || (table && entry->type != CatalogType::TABLE_ENTRY)) {
				THROW_SQL_ERROR(ERR_CODE(table ? ERRCODE_UNDEFINED_TABLE : ERRCODE_UNDEFINED_OBJECT),
				                ERR_MSG("relation \"", name.Name().GetIdentifierName(), "\" does not exist"));
			}
			target = entry;
			break;
		}
		case VacuumScope::ALL:
			break;
		}
	}

	auto vacuum = std::make_unique<LogicalVacuum>(std::move(stmt.info));
	vacuum->catalog = catalog;
	vacuum->target = target;

	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::move(vacuum);

	auto &properties = GetStatementProperties();
	if (catalog) {
		properties.RegisterDBRead(*catalog, context);
	}
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

BoundStatement Binder::Bind(VacuumStatement &stmt) {
	if (stmt.info->options.maintenance != VacuumMaintenance::NONE) {
		return BindVacuumMaintenance(stmt);
	}
	auto vacuum = std::make_unique<LogicalVacuum>(std::move(stmt.info));
	BindVacuumTable(*vacuum);

	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::move(vacuum);
	GetStatementProperties().return_type = StatementReturnType::NOTHING;
	return result;
}

BoundStatement Binder::Bind(ReindexStatement &stmt) {
	auto name = BindTableName(stmt.index);
	auto &parts = name.Path();
	const bool has_catalog = parts.size() >= 3;
	std::vector<Identifier> schema_path;
	for (idx_t i = has_catalog ? 1 : 0; i + 1 < parts.size(); i++) {
		if (!parts[i].empty()) {
			schema_path.push_back(parts[i]);
		}
	}
	const auto database = has_catalog ? parts.front() : DatabaseManager::GetDefaultDatabase(context);
	auto catalog = Catalog::GetCatalogEntry(context, database);
	if (!catalog) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_CATALOG_NAME),
		                ERR_MSG("database \"", database.GetIdentifierName(), "\" does not exist"));
	}

	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::make_unique<LogicalReindex>(*catalog, QualifiedName::FromCatalogSchema(database, schema_path, name.Name()));

	auto &properties = GetStatementProperties();
	properties.RegisterDBRead(*catalog, context);
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
