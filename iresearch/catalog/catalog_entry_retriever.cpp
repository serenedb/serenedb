#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/dependency_manager.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database_manager.hpp"

namespace duckdb {

void CatalogEntryRetriever::RecordBinding(const EntryLookupInfo &lookup_info, CatalogEntry &entry) {
	auto &catalog = entry.ParentCatalog();
	if (catalog.IsSystemCatalog() || catalog.IsTemporaryCatalog()) {
		return;
	}
	recorded_bindings->push_back(NameBinding {
	    lookup_info.GetCatalogType(), lookup_info.GetEntryIdentifier(), lookup_info.GetErrorContext().query_location,
	    catalog.GetName() == default_catalog ? Identifier() : catalog.GetName(),
	    DependencyManager::GetSchemaPath(catalog.GetCatalogTransaction(context), entry)});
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

LogicalType CatalogEntryRetriever::GetType(AclMode use, const QualifiedName &name, OnEntryNotFound on_entry_not_found) {
	EntryLookupInfo lookup_info(CatalogType::TYPE_ENTRY, name);
	auto result = GetEntry(use, lookup_info, on_entry_not_found);
	if (!result) {
		return LogicalType::INVALID;
	}
	auto &type_entry = result->Cast<TypeCatalogEntry>();
	return type_entry.user_type;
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
                                                                  const vector<Identifier> &schema_path,
                                                                  OnEntryNotFound on_entry_not_found) {
	return FindSchema(use, catalog, schema_path, on_entry_not_found).schema;
}

CatalogEntryLookup CatalogEntryRetriever::FindSchema(AclMode use, const Identifier &catalog,
                                                     const vector<Identifier> &schema_path,
                                                     OnEntryNotFound on_entry_not_found) {
	auto found = Catalog::FindSchema(*this, catalog, schema_path, on_entry_not_found);
	if (found.schema) {
		CheckUse(*found.schema, use);
		ReturnAndCallback(found.entry);
	}
	return found;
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

static vector<CatalogSearchEntry> SearchEntriesOfCatalogs(ClientContext &context, vector<CatalogSearchEntry> entries) {
	vector<CatalogSearchEntry> new_path;
	auto &db_manager = DatabaseManager::Get(context);
	for (auto &entry : entries) {
		if (IsInvalidCatalog(entry.GetCatalog()) || db_manager.IsReservedName(entry.GetCatalog())) {
			continue;
		}
		new_path.push_back(std::move(entry));
	}
	return new_path;
}

void CatalogEntryRetriever::SetSearchPath(vector<CatalogSearchEntry> entries, const Identifier &database) {
	search_path =
	    make_shared_ptr<CatalogSearchPath>(context, SearchEntriesOfCatalogs(context, std::move(entries)), false);
	recorded_bindings = nullptr;
	default_catalog = database;
}

void CatalogEntryRetriever::ReplaceSearchPath(vector<CatalogSearchEntry> entries, Identifier database) {
	search_path = make_shared_ptr<CatalogSearchPath>(context, std::move(entries));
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

void CatalogEntryRetriever::RecordBindings(const Identifier &database, vector<NameBinding> &bindings_p) {
	recorded_bindings = &bindings_p;
	default_catalog = database;
}

void CatalogEntryRetriever::SetSearchPath(vector<CatalogSearchEntry> entries) {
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

	this->search_path = make_shared_ptr<CatalogSearchPath>(context, std::move(new_path));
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
