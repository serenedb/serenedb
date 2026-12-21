#include "iresearch/iceberg/maintenance/maintenance_table_loader.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/exception.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_schema_set.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_table_set.hpp"

namespace duckdb {

namespace {

static IcebergSchemaEntry &LoadIcebergSchema(ClientContext &context, const QualifiedName &table_name,
                                             const std::string &function_name) {
	auto &catalog = Catalog::GetCatalog(context, table_name.Catalog());
	if (catalog.GetCatalogType() != "iceberg") {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
		                ERR_MSG(function_name, ": catalog '", table_name.Catalog().GetIdentifierName(),
		                        "' is not an Iceberg catalog (type='", catalog.GetCatalogType(), "')"));
	}
	auto &iceberg_catalog = catalog.Cast<IcebergCatalog>();

	auto &schema_set = iceberg_catalog.GetSchemas();
	schema_set.LoadEntries(context);
	auto schema_entry_opt =
	    schema_set.GetEntry(context, table_name.Schema().GetIdentifierName(), OnEntryNotFound::RETURN_NULL);
	if (!schema_entry_opt) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
		                ERR_MSG(function_name, ": schema '", table_name.Schema().GetIdentifierName(),
		                        "' not found in catalog '", table_name.Catalog().GetIdentifierName(), "'"));
	}
	return schema_entry_opt->Cast<IcebergSchemaEntry>();
}

} // namespace

std::shared_ptr<IcebergTable> ReloadIcebergTableShared(ClientContext &context, const QualifiedName &table_name,
                                                  const std::string &function_name) {
	auto &iceberg_schema = LoadIcebergSchema(context, table_name, function_name);
	auto &tables = iceberg_schema.tables;
	auto table_name_string = table_name.Name().GetIdentifierName();
	auto table_info = IcebergTable::CreatePlaceholder(iceberg_schema.ParentCatalog().Cast<IcebergCatalog>(),
	                                                  iceberg_schema, table_name_string);
	if (!tables.FillEntry(context, *table_info)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
		                ERR_MSG(function_name, ": table '", table_name_string, "' not found in schema '",
		                        table_name.Catalog().GetIdentifierName(), ".",
		                        table_name.Schema().GetIdentifierName(), "'"));
	}
	return table_info;
}

} // namespace duckdb
