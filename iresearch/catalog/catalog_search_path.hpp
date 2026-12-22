//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_search_path.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <functional>
#include "iresearch/common/enums/catalog_type.hpp"
#include <optional>
#include <string>
#include <vector>
#include "iresearch/common/types/value.hpp"

namespace duckdb {

class ClientContext;
class SchemaCatalogEntry;

struct CatalogSearchEntry {
	CatalogSearchEntry(Identifier catalog, Identifier schema, bool default_schema_precedence = false);

public:
	//! For unqualified non-table lookups, search this implicit catalog's default schema at its position in the search
	//! path rather than as a fallback
	bool DefaultSchemaPrecedence() const {
		return default_schema_precedence;
	}
	const Identifier &GetCatalog() const {
		return catalog;
	}
	void SetCatalog(Identifier new_catalog) {
		catalog = std::move(new_catalog);
	}
	const Identifier &GetSchema() const {
		return schema;
	}
	void SetSchema(Identifier new_schema) {
		schema = std::move(new_schema);
	}

	std::string ToString() const;
	static std::string ListToString(const std::vector<CatalogSearchEntry> &input);
	static CatalogSearchEntry Parse(std::string_view input);
	static std::vector<CatalogSearchEntry> ParseList(std::string_view input);

private:
	static CatalogSearchEntry ParseInternal(std::string_view input, idx_t &pos);
	static std::string WriteOptionallyQuoted(const Identifier &input);

private:
	Identifier catalog;
	Identifier schema;
	bool default_schema_precedence;
};

enum class CatalogSetPathType { SET_SCHEMA, SET_SCHEMAS, SET_DIRECTLY };

//! The schema search path, in order by which entries are searched if no schema entry is provided
class CatalogSearchPath {
public:
	DUCKDB_API explicit CatalogSearchPath(ClientContext &client_p);
	DUCKDB_API CatalogSearchPath(ClientContext &client_p, std::vector<CatalogSearchEntry> entries,
	                             bool session_objects = true);
	CatalogSearchPath(const CatalogSearchPath &other) = delete;

	//! The path the expressions of a table in this schema of a PostgreSQL-compatible catalog are bound with
	DUCKDB_API static std::shared_ptr<CatalogSearchPath> ForTable(ClientContext &context, const SchemaCatalogEntry &schema);

	DUCKDB_API void Set(CatalogSearchEntry new_value, CatalogSetPathType set_type);
	DUCKDB_API void Set(std::vector<CatalogSearchEntry> new_paths, CatalogSetPathType set_type);
	DUCKDB_API void Reset();
	//! Record a connection-level default restored on Reset() (RESET search_path,
	//! RESET ALL).
	DUCKDB_API void SetDefaultPaths(std::vector<CatalogSearchEntry> new_defaults);

	DUCKDB_API std::vector<CatalogSearchEntry> Get() const;
	const std::vector<CatalogSearchEntry> &GetSetPaths() const {
		return set_paths;
	}
	bool PostgresMode() const {
		return postgres_mode;
	}
	DUCKDB_API bool NamesTemporary(const CatalogSearchEntry &path) const;
	bool HidesTemporaryRoutines() const {
		return postgres_mode && temporary_first;
	}
	DUCKDB_API std::string SettingValue() const;
	//! Like GetSetPaths() but with the "$user" placeholder resolved via the
	//! session_user. Entries that fail to resolve are dropped.
	DUCKDB_API std::vector<CatalogSearchEntry> GetResolvedSetPaths() const;
	//! Cheap: returns the first user-set entry as stored (schema may be the
	//! literal "$user"). Use when only `.catalog` is needed.
	DUCKDB_API const CatalogSearchEntry &GetDefault() const;
	//! Returns the first user-set entry whose schema resolves (skips "$user"
	//! if no session user); falls back to GetDefault() if none resolve.
	DUCKDB_API CatalogSearchEntry GetResolvedDefault() const;
	//! Returns nullopt if the catalog exists but has no default schema
	DUCKDB_API std::optional<Identifier> GetDefaultSchema(ClientContext &context, const Identifier &catalog) const;
	DUCKDB_API Identifier GetDefaultCatalog(const Identifier &schema) const;
	//! Resolve a schema's catalog, falling back to the search-path default and then the default database.
	DUCKDB_API Identifier ResolveCatalog(const Identifier &schema) const;

	DUCKDB_API std::vector<Identifier> GetSchemasForCatalog(const Identifier &catalog) const;
	DUCKDB_API std::vector<Identifier> GetCatalogsForSchema(const Identifier &schema) const;

	DUCKDB_API std::vector<CatalogSearchEntry> GetImplicitSearchCatalogs() const;

	DUCKDB_API std::vector<CatalogSearchEntry> GetWithPrecedenceSchemas(ClientContext &context) const;

	DUCKDB_API bool SchemaInSearchPath(ClientContext &context, const Identifier &catalog_name,
	                                   const Identifier &schema_name) const;

private:
	//! Set paths without checking if they exist
	void SetPathsInternal(std::vector<CatalogSearchEntry> new_paths);
	std::string GetSetName(CatalogSetPathType set_type);

private:
	ClientContext &context;
	std::vector<CatalogSearchEntry> paths;
	bool session_objects = true;
	bool temporary_first = false;
	bool builtins_first_order = false;
	bool postgres_mode = false;
	//! Only the paths that were explicitly set (minus the always included paths)
	std::vector<CatalogSearchEntry> set_paths;
	//! Connection-level defaults restored by Reset() (RESET search_path / RESET ALL).
	std::vector<CatalogSearchEntry> default_paths;
};

} // namespace duckdb
