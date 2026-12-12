#include "iresearch/parser/parser.hpp"
#include "iresearch/catalog/default/default_views.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/main/config.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

struct DefaultView {
	const char *schema;
	const char *name;
	bool system_object;
	const char *sql;
	const char *references[8];
};

static const DefaultView internal_views[] = {
    {DEFAULT_SCHEMA, "constraints", true, "SELECT * FROM %s()", {"constraints"}},
    {DEFAULT_SCHEMA, "columns", true, "SELECT * FROM %s() WHERE NOT internal", {"columns"}},
    {DEFAULT_SCHEMA, "databases", true, "SELECT * FROM %s() WHERE NOT internal", {"databases"}},
    {DEFAULT_SCHEMA, "indexes", true, "SELECT * FROM %s()", {"indexes"}},
    {DEFAULT_SCHEMA, "schemas", true, "SELECT * FROM %s() WHERE NOT internal", {"schemas"}},
    {DEFAULT_SCHEMA, "tables", true, "SELECT * FROM %s() WHERE NOT internal", {"tables"}},
    {DEFAULT_SCHEMA, "types", true, "SELECT * FROM %s()", {"types"}},
    {DEFAULT_SCHEMA, "views", true, "SELECT * FROM %s() WHERE NOT internal", {"views"}},
    {DEFAULT_SCHEMA, "logs", true, "SELECT * FROM %s(denormalized_table=true)", {"logs"}},
    {nullptr, nullptr, false, nullptr, {}}};

struct DefaultViewNames {
	using ViewKey = std::pair<std::string_view, std::string_view>;

	vector<string> names;
	absl::flat_hash_map<ViewKey, idx_t, CaseInsensitivePairHash, CaseInsensitivePairEquality> views;
};

namespace {

struct DefaultViewNameTables {
	mutex lock;
	unordered_map<string, unique_ptr<DefaultViewNames>> by_prefix;
};

const DefaultViewNames &ViewNamesFor(const string &prefix) {
	static auto &tables = *new DefaultViewNameTables();
	lock_guard<mutex> guard(tables.lock);
	auto &table = tables.by_prefix[prefix];
	if (!table) {
		table = make_uniq<DefaultViewNames>();
		for (idx_t index = 0; internal_views[index].name != nullptr; index++) {
			auto &view = internal_views[index];
			table->names.push_back(view.system_object ? absl::StrCat(prefix, view.name) : string(view.name));
		}
		for (idx_t index = 0; index < table->names.size(); index++) {
			table->views.emplace(DefaultViewNames::ViewKey(internal_views[index].schema, table->names[index]), index);
		}
	}
	return *table;
}

} // namespace

DefaultViewGenerator::DefaultViewGenerator(Catalog &catalog, SchemaCatalogEntry &schema)
    : DefaultGenerator(catalog), schema(schema),
      view_names(ViewNamesFor(DBConfig::GetConfig(catalog.GetDatabase()).options.system_object_prefix)) {
}

unique_ptr<CreateViewInfo> DefaultViewGenerator::GetDefaultView(const Identifier &input_schema,
                                                                const Identifier &input_name) const {
	auto &views = view_names.views;
	auto it = views.find(DefaultViewNames::ViewKey(input_schema.GetIdentifierName(), input_name.GetIdentifierName()));
	if (it == views.end()) {
		return nullptr;
	}
	auto &view = internal_views[it->second];
	auto result = make_uniq<CreateViewInfo>();
	result->SetQualifiedName(QualifiedName({input_schema}, input_name));
	result->sql = SystemObjectSQL(view.sql, view.references);
	result->temporary = true;
	result->internal = true;
	auto parser = Parser::GetBuiltinParser();
	return CreateViewInfo::FromSelect(parser, std::move(result));
}

bool DefaultViewGenerator::ServesViewsOf(const Identifier &view_schema) const {
	return view_schema == DEFAULT_SCHEMA && ServesDefaults(schema.name, view_schema);
}

unique_ptr<CatalogEntry> DefaultViewGenerator::CreateDefaultEntry(ClientContext &context,
                                                                  const Identifier &entry_name) {
	unique_ptr<CreateViewInfo> info;
	if (ServesViewsOf(schema.name)) {
		info = GetDefaultView(schema.name, entry_name);
	}
	if (!info && ServesViewsOf(DEFAULT_SCHEMA)) {
		info = GetDefaultView(DEFAULT_SCHEMA, entry_name);
	}
	if (info) {
		return make_uniq_base<CatalogEntry, ViewCatalogEntry>(catalog, schema, *info);
	}
	return nullptr;
}

vector<Identifier> DefaultViewGenerator::GetDefaultEntries() {
	vector<Identifier> result;
	for (idx_t index = 0; index < view_names.names.size(); index++) {
		if (ServesViewsOf(internal_views[index].schema)) {
			result.emplace_back(view_names.names[index]);
		}
	}
	return result;
}

} // namespace duckdb
