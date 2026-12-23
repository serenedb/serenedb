#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"

namespace duckdb {
namespace {

bool IsInternalDatabase(const AttachedDatabase &database) {
	return database.IsSystem() || database.IsTemporary();
}

InsertionOrderPreservingMap<std::string> ListAttachOptions(AttachedDatabase &database) {
	InsertionOrderPreservingMap<std::string> options;
	for (const auto &[name, value] : database.GetAttachOptions()) {
		options.insert(name, value.ToString());
	}
	return options;
}

constexpr std::tuple DATABASE_COLUMNS {
    Col {"database_name", [](auto &row) -> auto & { return row->GetName(); }},
    Col {"database_oid", [](auto &row) { return row->oid; }},
    Col {"path",
         [](auto &row) {
	         auto &catalog = row->GetCatalog();
	         return IsInternalDatabase(*row) || catalog.InMemory() ? std::nullopt : std::optional {catalog.GetDBPath()};
         }},
    Col {"comment", [](auto &row) { return TextOf(row->comment); }},
    Col {"tags", [](auto &row) -> auto & { return row->tags; }},
    Col {"internal", [](auto &row) { return IsInternalDatabase(*row); }},
    Col {"type", [](auto &row) { return row->GetCatalog().GetCatalogType(); }},
    Col {"readonly", [](auto &row) { return row->IsReadOnly(); }},
    Col {"options", [](auto &row) { return ListAttachOptions(*row); }},
};

ListedRows<std::shared_ptr<AttachedDatabase>> ListDatabases(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<DuckDBSystemIncludeHiddenBindData>();
	auto databases = DatabaseManager::Get(context).GetDatabases(context);
	const auto needs_database = bind_data.DatabaseFilter(context);
	std::erase_if(databases, [&](const std::shared_ptr<AttachedDatabase> &database) {
		return (!bind_data.include_hidden && database->GetVisibility() == AttachVisibility::HIDDEN) ||
		       (needs_database && !needs_database(*database));
	});
	return databases;
}

} // namespace

void DuckDBDatabasesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<DATABASE_COLUMNS, ListDatabases>("sdb_databases"));
}

} // namespace duckdb
