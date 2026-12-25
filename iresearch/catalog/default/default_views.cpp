#include "iresearch/parser/parser.hpp"
#include "iresearch/catalog/default/default_views.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {

struct DefaultView {
	const char *schema;
	const char *name;
	const char *sql;
};

static const DefaultView internal_views[] = {
    {DEFAULT_SCHEMA, "sdb_constraints", "SELECT * FROM sdb_constraints()"},
    {DEFAULT_SCHEMA, "sdb_columns", "SELECT * FROM sdb_columns() WHERE NOT internal"},
    {DEFAULT_SCHEMA, "sdb_databases", "SELECT * FROM sdb_databases() WHERE NOT internal"},
    {DEFAULT_SCHEMA, "sdb_indexes", "SELECT * FROM sdb_indexes()"},
    {DEFAULT_SCHEMA, "sdb_schemas", "SELECT * FROM sdb_schemas() WHERE NOT internal"},
    {DEFAULT_SCHEMA, "sdb_tables", "SELECT * FROM sdb_tables() WHERE NOT internal"},
    {DEFAULT_SCHEMA, "sdb_types", "SELECT * FROM sdb_types()"},
    {DEFAULT_SCHEMA, "sdb_views", "SELECT * FROM sdb_views() WHERE NOT internal"},
    {DEFAULT_SCHEMA, "sdb_logs", "SELECT * FROM sdb_logs(denormalized_table=true)"},
    {nullptr, nullptr, nullptr}};

namespace {

using ViewKey = std::pair<std::string_view, std::string_view>;

const absl::flat_hash_map<ViewKey, idx_t, CaseInsensitivePairHash, CaseInsensitivePairEquality> &InternalViewIndex() {
	static const auto views = [] {
		absl::flat_hash_map<ViewKey, idx_t, CaseInsensitivePairHash, CaseInsensitivePairEquality> result;
		for (idx_t index = 0; internal_views[index].name != nullptr; index++) {
			result.emplace(ViewKey(internal_views[index].schema, internal_views[index].name), index);
		}
		return result;
	}();
	return views;
}

} // namespace

DefaultViewGenerator::DefaultViewGenerator(Catalog &catalog, SchemaCatalogEntry &schema)
    : DefaultGenerator(catalog), schema(schema) {
}

std::unique_ptr<CreateViewInfo> DefaultViewGenerator::GetDefaultView(const Identifier &input_schema,
                                                                const Identifier &input_name) const {
	auto &views = InternalViewIndex();
	auto it = views.find(ViewKey(input_schema.GetIdentifierName(), input_name.GetIdentifierName()));
	if (it == views.end()) {
		return nullptr;
	}
	auto &view = internal_views[it->second];
	auto result = std::make_unique<CreateViewInfo>();
	result->SetQualifiedName(QualifiedName({input_schema}, input_name));
	result->sql = view.sql;
	result->temporary = true;
	result->internal = true;
	auto parser = Parser::GetBuiltinParser();
	return CreateViewInfo::FromSelect(parser, std::move(result));
}

bool DefaultViewGenerator::ServesViewsOf(const Identifier &view_schema) const {
	return view_schema == DEFAULT_SCHEMA && ServesDefaults(schema.name, view_schema);
}

std::unique_ptr<CatalogEntry> DefaultViewGenerator::CreateDefaultEntry(ClientContext &context,
                                                                  const Identifier &entry_name) {
	std::unique_ptr<CreateViewInfo> info;
	if (ServesViewsOf(schema.name)) {
		info = GetDefaultView(schema.name, entry_name);
	}
	if (!info && ServesViewsOf(DEFAULT_SCHEMA)) {
		info = GetDefaultView(DEFAULT_SCHEMA, entry_name);
	}
	if (info) {
		return std::make_unique<ViewCatalogEntry>(catalog, schema, *info);
	}
	return nullptr;
}

std::vector<Identifier> DefaultViewGenerator::GetDefaultEntries() {
	std::vector<Identifier> result;
	for (idx_t index = 0; internal_views[index].name != nullptr; index++) {
		if (ServesViewsOf(internal_views[index].schema)) {
			result.emplace_back(internal_views[index].name);
		}
	}
	return result;
}

} // namespace duckdb
