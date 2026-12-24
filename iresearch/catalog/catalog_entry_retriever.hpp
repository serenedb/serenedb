//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry_retriever.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/functional/function_ref.h>
#include <functional>
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"
#include "iresearch/common/exception.hpp"
#include <string>
#include <string_view>
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/entry_lookup_info.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class ClientContext;
class Catalog;
class CatalogEntry;
class MacroCatalogEntry;
class MacroFunction;

using catalog_entry_callback_t = std::function<void(CatalogEntry &)>;

struct ActingRoles {
	optional_ptr<const RoleAccess> lookups;
	optional_ptr<const RoleAccess> privileges;
	optional_ptr<const RoleAccess> current_user;
	bool unchecked = false;
	bool security_definer = false;
	bool restricted = false;
	bool trigger_body = false;
};

struct NameBinding {
	CatalogType type = CatalogType::INVALID;
	Identifier name;
	QueryLocation location;
	Identifier catalog;
	std::vector<Identifier> schema_path;
};

struct ColumnNameBinding {
	Identifier relation;
	bool output = false;

	bool operator==(const ColumnNameBinding &other) const = default;
};

struct ResolvedNames {
	std::vector<NameBinding> entries;
	irs::containers::FlatHashMap<idx_t, ColumnNameBinding> columns;
	irs::containers::FlatHashMap<idx_t, std::vector<Identifier>> natural_joins;

	void AddColumn(QueryLocation location, ColumnNameBinding binding);
};

// Wraps the Catalog::GetEntry method
class CatalogEntryRetriever {
public:
	explicit CatalogEntryRetriever(ClientContext &context) : context(context) {
	}
	CatalogEntryRetriever(ClientContext &context, const ActingRoles &acting) : context(context), acting(&acting) {
	}
	CatalogEntryRetriever(ClientContext &context, const RoleAccess &role) : context(context), role(&role) {
	}
	CatalogEntryRetriever(NoCheckTag, ClientContext &context);
	CatalogEntryRetriever(const CatalogEntryRetriever &other)
	    : callback(other.callback), context(other.context), acting(other.acting), role(other.role) {
	}

public:
	void Inherit(const CatalogEntryRetriever &parent);
	ClientContext &GetContext() const {
		return context;
	}

	optional_ptr<CatalogEntry> GetEntry(AclMode use, const EntryLookupInfo &lookup_info,
	                                    OnEntryNotFound on_entry_not_found = OnEntryNotFound::THROW_EXCEPTION);
	CatalogEntryLookup Find(AclMode use, const EntryLookupInfo &lookup_info, OnEntryNotFound on_entry_not_found);
	void Adopt(const EntryLookupInfo &lookup_info, CatalogEntry &entry);
	template <class T>
	T &GetEntry(AclMode use, const QualifiedName &name) {
		auto entry = GetEntry(AclMode::NoRights, EntryLookupInfo(T::Type, name), OnEntryNotFound::THROW_EXCEPTION);
		if (entry->type != T::Type) {
			throw CatalogException("%s is not an %s", name.Name().GetIdentifierName(), T::Name);
		}
		CheckUse(*entry, use);
		return entry->template Cast<T>();
	}
	optional_ptr<SchemaCatalogEntry> GetSchema(AclMode use, const EntryLookupInfo &schema_lookup,
	                                           OnEntryNotFound on_entry_not_found = OnEntryNotFound::THROW_EXCEPTION);
	optional_ptr<SchemaCatalogEntry> GetSchema(AclMode use, const Identifier &catalog,
	                                           const std::vector<Identifier> &schema_path,
	                                           OnEntryNotFound on_entry_not_found);
	CatalogEntryLookup FindSchema(AclMode use, const Identifier &catalog, const std::vector<Identifier> &schema_path,
	                              OnEntryNotFound on_entry_not_found);
	SchemaCatalogEntry &ResolveSchema(AclMode use, const Identifier &catalog, std::string_view name);

	const CatalogSearchPath &GetSearchPath() const;
	const std::shared_ptr<CatalogSearchPath> &FunctionSearchPath() const {
		return function_search_path;
	}
	void SetSearchPath(std::vector<CatalogSearchEntry> entries);
	//! A table's expressions store names, so they are bound with a path that doesn't depend on the session:
	//! a temporary object, a search_path or an object created later can't change what a stored name means.
	//! TODO(mkornaukhov): store OIDs in table expressions instead of names.
	void SetTableSearchPath(const SchemaCatalogEntry &schema);
	void SetSearchPath(std::vector<CatalogSearchEntry> entries, const Identifier &database);
	void ReplaceSearchPath(std::vector<CatalogSearchEntry> entries, Identifier database = Identifier());
	void SwapSearchPath(CatalogEntryRetriever &other);
	Identifier DefaultCatalog() const;
	void RecordBindings(const Identifier &database, ResolvedNames &names);
	optional_ptr<ResolvedNames> RecordedBindings() const {
		return recorded_bindings;
	}

	void SetCallback(catalog_entry_callback_t callback);
	catalog_entry_callback_t GetCallback();

	optional_ptr<BoundAtClause> GetAtClause() const;
	void SetAtClause(optional_ptr<BoundAtClause> at_clause);

	DUCKDB_API const RoleAccess &LookupRole() const;
	DUCKDB_API bool SkipsTemporaryRoutines() const;
	DUCKDB_API bool Shows(const CatalogEntry &entry) const;
	DUCKDB_API bool Shows(const CatalogEntry &entry, const SchemaView &schema) const;
	DUCKDB_API bool ShowsOverload(const MacroCatalogEntry &macro, const MacroFunction &overload) const;
	DUCKDB_API SchemaView View(const SchemaCatalogEntry &schema) const;
	DUCKDB_API bool Shows(AttachedDatabase &database) const;
	DUCKDB_API void
	VisitSearchSchemas(absl::FunctionRef<void(const Identifier &name, SchemaCatalogEntry &schema)> visit);

private:
	optional_ptr<CatalogEntry> ReturnAndCallback(optional_ptr<CatalogEntry> result);
	void RecordBinding(const EntryLookupInfo &lookup_info, CatalogEntry &entry);
	void CheckUse(CatalogEntry &entry, AclMode use);

private:
	//! (optional) callback, called on every successful entry retrieval
	catalog_entry_callback_t callback = nullptr;
	ClientContext &context;
	std::shared_ptr<CatalogSearchPath> search_path;
	std::shared_ptr<CatalogSearchPath> function_search_path;
	optional_ptr<BoundAtClause> at_clause;
	optional_ptr<const ActingRoles> acting;
	optional_ptr<const RoleAccess> role;
	optional_ptr<ResolvedNames> recorded_bindings;
	Identifier default_catalog;
};

} // namespace duckdb
