#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

void ResolvedNames::AddColumn(QueryLocation location, ColumnNameBinding binding) {
	if (!location.IsValid()) {
		return;
	}
	auto [entry, added] = columns.try_emplace(location.Start(), binding);
	if (!added && entry->second != binding) {
		entry->second = {};
	}
}

void CatalogEntryRetriever::RecordBinding(const EntryLookupInfo &lookup_info, CatalogEntry &entry) {
	auto &catalog = entry.ParentCatalog();
	if (catalog.IsSystemCatalog() || catalog.IsTemporaryCatalog()) {
		return;
	}
	recorded_bindings->entries.push_back(NameBinding {
	    lookup_info.GetCatalogType(), lookup_info.GetEntryIdentifier(), lookup_info.GetErrorContext().query_location,
	    catalog.GetName() == default_catalog ? Identifier() : catalog.GetName(),
	    GetSchemaPath(catalog.GetCatalogTransaction(context), entry)});
}

CatalogEntryRetriever::CatalogEntryRetriever(NoCheckTag, ClientContext &context)
    : context(context), role(&RoleAccess::System()) {
}

optional_ptr<CatalogEntry> CatalogEntryRetriever::GetEntry(AclMode use, const EntryLookupInfo &lookup_info,
                                                           OnEntryNotFound on_entry_not_found) {
	return Find(use, lookup_info, on_entry_not_found).entry;
}

CatalogEntryLookup CatalogEntryRetriever::Find(AclMode use, const EntryLookupInfo &lookup_info,
                                               OnEntryNotFound on_entry_not_found) {
	auto found = Catalog::Find(*this, lookup_info, on_entry_not_found);
	if (found.entry && recorded_bindings && IsInvalidCatalog(lookup_info.GetCatalog()) &&
	    IsInvalidSchema(lookup_info.GetSchema())) {
		RecordBinding(lookup_info, *found.entry);
	}
	if (found.entry) {
		CheckUse(*found.entry, use);
		ReturnAndCallback(found.entry);
	}
	return found;
}

void CatalogEntryRetriever::Adopt(const EntryLookupInfo &lookup_info, CatalogEntry &entry) {
	if (recorded_bindings) {
		RecordBinding(lookup_info, entry);
	}
	ReturnAndCallback(&entry);
}

optional_ptr<SchemaCatalogEntry> CatalogEntryRetriever::GetSchema(AclMode use, const EntryLookupInfo &schema_lookup_p,
                                                                  OnEntryNotFound on_entry_not_found) {
	EntryLookupInfo schema_lookup(schema_lookup_p, at_clause);
	auto result = Catalog::FindSchema(*this, schema_lookup, on_entry_not_found).schema;
	if (!result) {
		return result;
	}
	CheckUse(*result, use);
	if (callback) {
		// Call the callback if it's set
		callback(*result);
	}
	return result;
}

optional_ptr<SchemaCatalogEntry> CatalogEntryRetriever::GetSchema(AclMode use, const Identifier &catalog,
                                                                  const std::vector<Identifier> &schema_path,
                                                                  OnEntryNotFound on_entry_not_found) {
	return FindSchema(use, catalog, schema_path, on_entry_not_found).schema;
}

CatalogEntryLookup CatalogEntryRetriever::FindSchema(AclMode use, const Identifier &catalog,
                                                     const std::vector<Identifier> &schema_path,
                                                     OnEntryNotFound on_entry_not_found) {
	auto found = Catalog::FindSchema(*this, catalog, schema_path, on_entry_not_found);
	if (found.schema) {
		CheckUse(*found.schema, use);
		ReturnAndCallback(found.entry);
	}
	return found;
}

SchemaCatalogEntry &CatalogEntryRetriever::ResolveSchema(AclMode use, const Identifier &catalog,
                                                         std::string_view name) {
	std::vector<Identifier> path;
	if (!QualifiedName::TryParseComponents(name, path)) {
		path.clear();
		path.emplace_back(name);
		return *GetSchema(use, catalog, path, OnEntryNotFound::THROW_EXCEPTION);
	}
	if (name.empty() || name.back() == '.' ||
	    absl::c_any_of(path, [](const Identifier &part) { return part.empty(); })) {
		path.clear();
		path.emplace_back(name);
		if (auto schema = GetSchema(use, catalog, path, OnEntryNotFound::RETURN_NULL)) {
			return *schema;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_NAME), ERR_MSG("invalid schema path \"", name, "\""),
		                ERR_HINT("A schema path has no empty components. Double-quote a schema name that contains a "
		                         "period or a double quote, as in '\"my.schema\"'."));
	}
	if (path.size() == 1 && path[0].GetIdentifierName() == name) {
		return *GetSchema(use, catalog, path, OnEntryNotFound::THROW_EXCEPTION);
	}
	if (auto schema = GetSchema(use, catalog, path, OnEntryNotFound::RETURN_NULL)) {
		return *schema;
	}
	if (auto schema = GetSchema(use, catalog, {Identifier(name)}, OnEntryNotFound::RETURN_NULL)) {
		return *schema;
	}
	return *GetSchema(use, catalog, path, OnEntryNotFound::THROW_EXCEPTION);
}

const RoleAccess &CatalogEntryRetriever::LookupRole() const {
	return role ? *role : acting && acting->lookups ? *acting->lookups : Role(context);
}

void CatalogEntryRetriever::CheckUse(CatalogEntry &entry, AclMode use) {
	if (use == AclMode::NoRights || (!role && acting && acting->unchecked)) {
		return;
	}
	Check(context,
	      role                           ? *role
	      : acting && acting->privileges ? *acting->privileges
	                                     : Role(context),
	      entry, use)
	    .Require();
}

optional_ptr<CatalogEntry> CatalogEntryRetriever::ReturnAndCallback(optional_ptr<CatalogEntry> result) {
	if (!result) {
		return result;
	}
	if (callback) {
		// Call the callback if it's set
		callback(*result);
	}
	return result;
}

void CatalogEntryRetriever::Inherit(const CatalogEntryRetriever &parent) {
	this->callback = parent.callback;
	this->search_path = parent.search_path;
	this->function_search_path = parent.function_search_path;
	this->at_clause = parent.at_clause;
	this->recorded_bindings = parent.recorded_bindings;
	this->default_catalog = parent.default_catalog;
}

const CatalogSearchPath &CatalogEntryRetriever::GetSearchPath() const {
	if (search_path) {
		return *search_path;
	}
	return *ClientData::Get(context).catalog_search_path;
}

bool CatalogEntryRetriever::SkipsTemporaryRoutines() const {
	return GetSearchPath().HidesTemporaryRoutines() || (acting && (acting->security_definer || acting->trigger_body));
}

static std::vector<CatalogSearchEntry> SearchEntriesOfCatalogs(ClientContext &context, std::vector<CatalogSearchEntry> entries) {
	std::vector<CatalogSearchEntry> new_path;
	auto &db_manager = DatabaseManager::Get(context);
	for (auto &entry : entries) {
		if (IsInvalidCatalog(entry.GetCatalog()) || db_manager.IsReservedName(entry.GetCatalog())) {
			continue;
		}
		new_path.push_back(std::move(entry));
	}
	return new_path;
}

void CatalogEntryRetriever::SetSearchPath(std::vector<CatalogSearchEntry> entries, const Identifier &database) {
	search_path =
	    std::make_shared<CatalogSearchPath>(context, SearchEntriesOfCatalogs(context, std::move(entries)), false);
	recorded_bindings = nullptr;
	default_catalog = database;
}

void CatalogEntryRetriever::ReplaceSearchPath(std::vector<CatalogSearchEntry> entries, Identifier database) {
	search_path = std::make_shared<CatalogSearchPath>(context, std::move(entries));
	function_search_path = search_path;
	recorded_bindings = nullptr;
	default_catalog = std::move(database);
}

void CatalogEntryRetriever::SwapSearchPath(CatalogEntryRetriever &other) {
	std::swap(search_path, other.search_path);
	std::swap(function_search_path, other.function_search_path);
	std::swap(recorded_bindings, other.recorded_bindings);
	std::swap(default_catalog, other.default_catalog);
}

Identifier CatalogEntryRetriever::DefaultCatalog() const {
	return IsInvalidCatalog(default_catalog) ? DatabaseManager::TryGetDefaultDatabase(context) : default_catalog;
}

void CatalogEntryRetriever::RecordBindings(const Identifier &database, ResolvedNames &names) {
	recorded_bindings = &names;
	default_catalog = database;
}

void CatalogEntryRetriever::SetSearchPath(std::vector<CatalogSearchEntry> entries) {
	recorded_bindings = nullptr;
	auto new_path = SearchEntriesOfCatalogs(context, std::move(entries));
	if (new_path.empty()) {
		return;
	}

	const auto database = DefaultCatalog();
	for (auto path : GetSearchPath().GetSetPaths()) {
		if (IsInvalidCatalog(path.GetCatalog())) {
			path.SetCatalog(database);
			if (IsInvalidCatalog(path.GetCatalog())) {
				continue;
			}
		}
		new_path.push_back(std::move(path));
	}

	this->search_path = std::make_shared<CatalogSearchPath>(context, std::move(new_path));
}

void CatalogEntryRetriever::SetTableSearchPath(const SchemaCatalogEntry &schema) {
	auto &catalog = schema.ParentCatalog();
	if (catalog.Compatibility() != SqlCompatibility::POSTGRES || catalog.IsTemporaryCatalog()) {
		SetSearchPath({CatalogSearchEntry(catalog.GetName(), schema.name)});
		return;
	}
	D_ASSERT(!catalog.IsSystemCatalog());
	this->search_path = CatalogSearchPath::ForTable(context, schema);
}

optional_ptr<BoundAtClause> CatalogEntryRetriever::GetAtClause() const {
	return at_clause;
}

void CatalogEntryRetriever::SetAtClause(optional_ptr<BoundAtClause> at_clause_p) {
	at_clause = at_clause_p;
}

void CatalogEntryRetriever::SetCallback(catalog_entry_callback_t callback) {
	this->callback = std::move(callback);
}

catalog_entry_callback_t CatalogEntryRetriever::GetCallback() {
	return callback;
}

} // namespace duckdb
