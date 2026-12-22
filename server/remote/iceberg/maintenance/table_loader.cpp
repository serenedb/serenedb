#include "server/remote/iceberg/maintenance/table_loader.hpp"

#include "server/catalog/catalog.hpp"
#include "server/catalog/on_entry_not_found.hpp"
#include "iresearch/utils/error/exception.hpp"

#include "server/remote/iceberg/catalog/schema_entry.hpp"
#include "server/remote/iceberg/catalog/table_schema_version.hpp"
#include "server/remote/iceberg/catalog/table.hpp"
#include "server/remote/iceberg/catalog/catalog.hpp"
#include "server/remote/iceberg/catalog/schema_set.hpp"
#include "server/remote/iceberg/catalog/table_set.hpp"

namespace duckdb {

namespace {

static IcebergSchemaEntry &LoadIcebergSchema(ClientContext &context, const QualifiedName &table_name,
                                             const std::string &function_name) {
	auto &catalog = Catalog::GetCatalog(context, table_name.Catalog());
	if (catalog.GetCatalogType() != "iceberg") {
		throw InvalidInputException("%s: catalog '%s' is not an Iceberg catalog (type='%s')", function_name,
		                            table_name.Catalog().GetIdentifierName(), catalog.GetCatalogType());
	}
	auto &iceberg_catalog = catalog.Cast<IcebergCatalog>();

	auto &schema_set = iceberg_catalog.GetSchemas();
	schema_set.LoadEntries(context);
	auto schema_entry_opt =
	    schema_set.GetEntry(context, table_name.Schema().GetIdentifierName(), OnEntryNotFound::RETURN_NULL);
	if (!schema_entry_opt) {
		throw InvalidInputException("%s: schema '%s' not found in catalog '%s'", function_name,
		                            table_name.Schema().GetIdentifierName(), table_name.Catalog().GetIdentifierName());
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
		throw InvalidInputException("%s: table '%s' not found in schema '%s.%s'", function_name, table_name_string,
		                            table_name.Catalog().GetIdentifierName(), table_name.Schema().GetIdentifierName());
	}
	return table_info;
}

} // namespace duckdb
