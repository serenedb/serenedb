#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"

namespace duckdb {
namespace {

constexpr std::tuple VIEW_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"view_name", listed::NAME},
    Col {"view_oid", listed::OID},
    Col {"comment", listed::COMMENT},
    Col {"tags", listed::TAGS},
    Col {"internal", listed::INTERNAL},
    Col {"temporary", listed::TEMPORARY},
    Col {"column_count",
         [](auto &row) {
	         const auto columns = row.entry.GetColumnInfo();
	         return columns ? std::optional {columns->types.size()} : std::nullopt;
         }},
    Col {"sql", listed::SQL},
    Col {"is_bound", [](auto &row) { return static_cast<bool>(row.entry.GetColumnInfo()); }},
};

} // namespace

void DuckDBViewsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<VIEW_COLUMNS, ListEntries<ViewCatalogEntry>>("sdb_views"));
}

} // namespace duckdb
