#include "iresearch/catalog/catalog_entry/coordinate_system_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {
namespace {

struct ListedCoordinateSystem {
	SchemaCatalogEntry &schema;
	CoordinateSystemCatalogEntry &entry;
	std::optional<idx_t> oid;
};

constexpr std::tuple COORDINATE_SYSTEM_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"crs_oid", &ListedCoordinateSystem::oid},
    Col {"crs_name", listed::NAME},
    Col {"auth_name", [](auto &row) -> auto & { return row.entry.authority; }},
    Col {"auth_code", [](auto &row) -> auto & { return row.entry.code; }},
    Col {"projjson", [](auto &row) -> auto & { return row.entry.projjson_definition; }},
    Col {"wkt2_2019", [](auto &row) -> auto & { return row.entry.wkt2_2019_definition; }},
};

ListedRows<ListedCoordinateSystem> ListCoordinateSystems(ClientContext &context, TableFunctionInitInput &) {
	irs::containers::FlatHashSet<idx_t> oids;
	std::vector<ListedCoordinateSystem> rows;
	for (SchemaCatalogEntry &schema : Catalog::GetAllSchemas(CatalogEntryRetriever(NoCheck, context), false, nullptr,
	                                                         {CatalogType::COORDINATE_SYSTEM_ENTRY})) {
		ScanListed<CoordinateSystemCatalogEntry>(context, schema, [&](CoordinateSystemCatalogEntry &system) {
			rows.emplace_back(schema, system,
			                  oids.insert(system.oid).second ? std::optional {system.oid} : std::nullopt);
		});
	}
	return rows;
}

} // namespace

void DuckDBCoordinateSystemsFun::RegisterFunction(BuiltinFunctions &set) {
	auto function = ListingFunction<COORDINATE_SYSTEM_COLUMNS, ListCoordinateSystems>("sdb_coordinate_systems");
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
