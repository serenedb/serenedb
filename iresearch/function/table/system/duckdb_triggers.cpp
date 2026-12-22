#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/main/attached_database.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {
namespace {

constexpr std::tuple TRIGGER_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"trigger_name", listed::NAME},
    Col {"trigger_oid", listed::OID},
    Col {"table_name", [](auto &row) -> auto & { return row.entry.base_table->Table(); }},
    Col {"action_timing", [](auto &row) { return magic_enum::enum_name(row.entry.timing); }},
    Col {"event_manipulation", [](auto &row) { return magic_enum::enum_name(row.entry.event_type); }},
    Col {"columns", [](auto &row) -> auto & { return row.entry.columns; }},
    Col {"for_each", [](auto &row) { return magic_enum::enum_name(row.entry.for_each); }},
    Col {"comment", listed::COMMENT},
    Col {"tags", listed::TAGS},
    Col {"temporary", listed::TEMPORARY},
    Col {"sql", listed::SQL},
};

ListedRows<ListedEntry<TriggerCatalogEntry>> ListTriggers(ClientContext &context, TableFunctionInitInput &input) {
	const auto needs_database = input.bind_data->Cast<DuckDBSystemIncludeHiddenBindData>().DatabaseFilter(context);
	std::vector<ListedEntry<TriggerCatalogEntry>> rows;
	for (SchemaCatalogEntry &schema :
	     Catalog::GetAllSchemas(CatalogEntryRetriever(NoCheck, context), false, [&](AttachedDatabase &database) {
		     return database.GetCatalog().Compatibility() == SqlCompatibility::POSTGRES &&
		            (!needs_database || needs_database(database));
	     })) {
		ScanListed<TableCatalogEntry>(context, schema, [&](TableCatalogEntry &table) {
			std::vector<TriggerCatalogEntry *> triggers;
			table.ScanTriggers(table.catalog.GetCatalogTransaction(context), [&](CatalogEntry &trigger) {
				triggers.push_back(&trigger.Cast<TriggerCatalogEntry>());
			});
			for (auto *trigger : triggers) {
				rows.emplace_back(schema, *trigger);
			}
		});
	}
	return rows;
}

} // namespace

void DuckDBTriggersFun::RegisterFunction(BuiltinFunctions &set) {
	auto function =
	    ListingFunction<TRIGGER_COLUMNS, ListTriggers, DuckDBSystemIncludeHiddenBindData::Bind>("sdb_triggers");
	function.pushdown_complex_filter = DuckDBSystemIncludeHiddenBindData::PushdownDatabaseFilters;
	function.required_capability = RoleCapability::Superuser;
	set.AddFunction(std::move(function));
}

} // namespace duckdb
