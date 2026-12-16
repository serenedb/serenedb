#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"

#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/parser/parsed_data/alter_table_function_info.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

constexpr const char *TableFunctionCatalogEntry::Name;

TableFunctionCatalogEntry::TableFunctionCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                     CreateTableFunctionInfo &info)
    : FunctionEntry(CatalogType::TABLE_FUNCTION_ENTRY, catalog, schema, info), functions(std::move(info.functions)) {
	D_ASSERT(this->functions.Size() > 0);
	functions.name = name;
	functions.ApplyToFunctions([&](TableFunction &function) { FinalizeFunction(function); });
}

void TableFunctionCatalogEntry::FinalizeFunction(TableFunction &function) const {
	function.SetQualifiedName(GetQualifiedName(name));
}

std::unique_ptr<CatalogEntry> TableFunctionCatalogEntry::AlterEntry(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type != AlterType::ALTER_TABLE_FUNCTION) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Attempting to alter TableFunctionCatalogEntry with unsupported alter type"));
	}
	auto &function_info = info.Cast<AlterTableFunctionInfo>();
	if (function_info.alter_table_function_type != AlterTableFunctionType::ADD_FUNCTION_OVERLOADS) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INTERNAL_ERROR),
		    ERR_MSG("Attempting to alter TableFunctionCatalogEntry with unsupported alter table function type"));
	}
	auto &add_overloads = function_info.Cast<AddTableFunctionOverloadInfo>();

	TableFunctionSet new_set = functions;
	if (!new_set.MergeFunctionSet(add_overloads.new_overloads)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
		                ERR_MSG("Failed to add new function overloads to function ", SQLQuotedIdentifier::ToString(name),
		                        ": function already exists"));
	}
	CreateTableFunctionInfo new_info(std::move(new_set));
	new_info.internal = internal;
	return std::make_unique<TableFunctionCatalogEntry>(catalog, ParentSchema(transaction), new_info);
}

} // namespace duckdb
