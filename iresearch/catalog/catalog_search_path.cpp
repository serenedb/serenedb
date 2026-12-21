#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/catalog/default/default_schemas.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/transaction/meta_transaction.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

namespace duckdb {

CatalogSearchEntry::CatalogSearchEntry(Identifier catalog_p, Identifier schema_p, bool default_schema_precedence_p)
    : catalog(std::move(catalog_p)), schema(std::move(schema_p)),
      default_schema_precedence(default_schema_precedence_p) {
}

std::string CatalogSearchEntry::ToString() const {
	if (catalog.empty()) {
		return WriteOptionallyQuoted(schema);
	} else {
		return absl::StrCat(WriteOptionallyQuoted(catalog), ".", WriteOptionallyQuoted(schema));
	}
}

std::string CatalogSearchEntry::WriteOptionallyQuoted(const Identifier &input_p) {
	auto &input = input_p.GetIdentifierName();
	// PG-compliant: always quote the "$user" placeholder so it is visually
	// distinct from a schema literally named $user.
	if (input == "$user") {
		return "\"$user\"";
	}
	// PG-compliant: leave unquoted only if the identifier is either a run of digits
	// or a lower-case identifier [a-z_][a-z0-9_]*. Anything else (uppercase,
	// leading digit followed by letters, `.`, `,`, `"`, `$`, spaces, ...)
	// needs quoting.
	bool needs_quote = input.empty();
	if (!needs_quote) {
		const bool all_digits = absl::c_all_of(input, [](char c) { return c >= '0' && c <= '9'; });
		if (!all_digits) {
			char first = input.front();
			if (!((first >= 'a' && first <= 'z') || first == '_')) {
				needs_quote = true;
			} else {
				for (idx_t i = 1; i < input.size() && !needs_quote; i++) {
					char c = input[i];
					if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) {
						needs_quote = true;
					}
				}
			}
		}
	}
	if (needs_quote) {
		return absl::StrCat("\"", absl::StrReplaceAll(input, {{"\"", "\"\""}}), "\"");
	}
	return input;
}

std::string CatalogSearchEntry::ListToString(const std::vector<CatalogSearchEntry> &input) {
	return absl::StrJoin(input, ", ", ToStringFormatter());
}

CatalogSearchEntry CatalogSearchEntry::ParseInternal(std::string_view input, idx_t &idx) {
	std::string catalog;
	std::string schema;
	std::string entry;
	idx_t quoted_size = 0;
	bool finished = false;
normal:
	idx = input.size() - absl::StripLeadingAsciiWhitespace(input.substr(idx)).size();
	for (; idx < input.size();) {
		if (input[idx] == '"') {
			std::string quoted;
			if (!StringUtil::TryParseQuotedString(input, idx, quoted)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				                ERR_MSG("Unterminated quote in qualified name!"));
			}
			entry += quoted;
			quoted_size = entry.size();
		} else if (input[idx] == '.') {
			goto separator;
		} else if (input[idx] == ',') {
			finished = true;
			goto separator;
		} else {
			entry += input[idx++];
		}
	}
	finished = true;
	goto separator;
separator:
	entry.resize(quoted_size + absl::StripTrailingAsciiWhitespace(std::string_view(entry).substr(quoted_size)).size());
	if (entry.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Unexpected dot - empty CatalogSearchEntry"));
	}
	if (schema.empty()) {
		// if we parse one entry it is the schema
		schema = std::move(entry);
	} else if (catalog.empty()) {
		// if we parse two entries it is [catalog.schema]
		catalog = std::move(schema);
		schema = std::move(entry);
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Too many dots - expected [schema] or [catalog.schema] for CatalogSearchEntry"));
	}
	entry = "";
	quoted_size = 0;
	idx++;
	if (finished) {
		goto final;
	}
	goto normal;
final:
	if (schema.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Unexpected end of entry - empty CatalogSearchEntry"));
	}
	return CatalogSearchEntry(Identifier(std::move(catalog)), Identifier(std::move(schema)));
}

CatalogSearchEntry CatalogSearchEntry::Parse(std::string_view input) {
	idx_t pos = 0;
	auto result = ParseInternal(input, pos);
	if (pos < input.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("Failed to convert entry \"", input, "\" to CatalogSearchEntry - expected a single entry"));
	}
	return result;
}

std::vector<CatalogSearchEntry> CatalogSearchEntry::ParseList(std::string_view input) {
	idx_t pos = 0;
	std::vector<CatalogSearchEntry> result;
	while (pos < input.size()) {
		result.push_back(ParseInternal(input, pos));
	}
	return result;
}

CatalogSearchPath::CatalogSearchPath(ClientContext &context_p, std::vector<CatalogSearchEntry> entries,
                                     bool session_objects_p)
    : context(context_p), session_objects(session_objects_p) {
	SetPathsInternal(std::move(entries));
}

std::shared_ptr<CatalogSearchPath> CatalogSearchPath::ForTable(ClientContext &context, const SchemaCatalogEntry &schema) {
	// pg_catalog, the table's schema, the database's default schema and any schema of the table's database
	static constexpr idx_t MAX_TABLE_PATH_SIZE = 4;
	auto &catalog = schema.ParentCatalog();
	auto &catalog_name = catalog.GetName();
	auto default_schema = catalog.GetDefaultSchema();
	D_ASSERT(default_schema);
	const bool is_nested = !schema.GetParentSchemaPath().empty();
	const bool is_default_schema = !is_nested && schema.name == *default_schema;

	std::vector<CatalogSearchEntry> paths;
	paths.reserve(MAX_TABLE_PATH_SIZE);
	// built-ins first, so an object created later in the table's schema can't shadow one
	paths.emplace_back(catalog_name, "pg_catalog");
	if (!is_nested) {
		paths.emplace_back(catalog_name, schema.name);
	}
	if (!is_default_schema) {
		paths.emplace_back(catalog_name, *default_schema);
	}
	// a schema-qualified name without a database resolves in the table's database
	paths.emplace_back(catalog_name, INVALID_SCHEMA);

	auto result = std::make_shared<CatalogSearchPath>(context, std::vector<CatalogSearchEntry>());
	result->paths = std::move(paths);
	return result;
}

CatalogSearchPath::CatalogSearchPath(ClientContext &context_p)
    : CatalogSearchPath(context_p, {CatalogSearchEntry(Identifier::InvalidCatalog(), Identifier::DefaultSchema())}) {
	default_paths = set_paths;
}

void CatalogSearchPath::Reset() {
	// Restore to the connection-level defaults.
	SetPathsInternal(default_paths);
	context.BumpBindingGeneration();
}

void CatalogSearchPath::SetDefaultPaths(std::vector<CatalogSearchEntry> new_defaults) {
	for (auto &entry : new_defaults) {
		if (entry.GetSchema().empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("SetDefaultPaths requires a schema in every entry"));
		}
	}
	default_paths = std::move(new_defaults);
}

std::string CatalogSearchPath::GetSetName(CatalogSetPathType set_type) {
	switch (set_type) {
	case CatalogSetPathType::SET_SCHEMA:
		return "SET schema";
	case CatalogSetPathType::SET_SCHEMAS:
		return "SET search_path";
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unrecognized CatalogSetPathType"));
	}
}

void CatalogSearchPath::Set(std::vector<CatalogSearchEntry> new_paths, CatalogSetPathType set_type) {
	if (set_type == CatalogSetPathType::SET_SCHEMA && new_paths.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG(GetSetName(set_type), " can set only 1 schema. This has ", new_paths.size()));
	}
	CatalogEntryRetriever retriever(context);
	for (auto &path : new_paths) {
		if (set_type == CatalogSetPathType::SET_DIRECTLY) {
			if (path.GetCatalog().empty() || path.GetSchema().empty()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
				                ERR_MSG("SET_WITHOUT_VERIFICATION requires a fully qualified set path"));
			}
			continue;
		}
		auto schema_entry =
		    Catalog::FindSchema(retriever,
		                        EntryLookupInfo(CatalogType::SCHEMA_ENTRY,
		                                        QualifiedName(path.GetCatalog(), Identifier(), path.GetSchema())),
		                        OnEntryNotFound::RETURN_NULL)
		        .schema;
		if (schema_entry) {
			// we are setting a schema - update the catalog and schema
			if (path.GetCatalog().empty()) {
				path.SetCatalog(GetDefault().GetCatalog());
			}
			continue;
		}
		// only schema supplied - check if this is a catalog instead
		if (path.GetCatalog().empty()) {
			auto catalog = path.GetSchema() == "$user" ? optional_ptr<Catalog>()
			                                           : Catalog::GetCatalogEntry(retriever, path.GetSchema());
			const bool schema_only = set_type == CatalogSetPathType::SET_SCHEMAS && catalog &&
			                         (catalog->Compatibility() == SqlCompatibility::POSTGRES ||
			                          catalog->GetAttached().ForeignServer().IsValid());
			if (catalog && !schema_only && retriever.Shows(catalog->GetAttached())) {
				auto default_schema = catalog->GetDefaultSchema();
				if (default_schema) {
					auto schema = catalog->GetSchema(context, *default_schema, OnEntryNotFound::RETURN_NULL);
					if (schema) {
						path.SetCatalog(path.GetSchema());
						path.SetSchema(schema->name);
						continue;
					}
				}
			}
			// PG-compliant: silently accept unknown schemas in the search path. Default the catalog to
			// the current DB; later lookups against the missing schema will just be skipped during
			// search-path resolution. SET schema / USE name a single target, which PostgreSQL has no
			// equivalent of, so those keep DuckDB's check that the target exists.
			if (set_type == CatalogSetPathType::SET_SCHEMA) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
				                ERR_MSG(GetSetName(set_type), ": No catalog + schema named \"", path.ToString(),
				                        "\" found."));
			}
			path.SetCatalog(GetDefault().GetCatalog());
			continue;
		}
		// Explicit catalog.schema. A valid catalog with an unknown schema is
		// PG-compliant (the entry is just skipped at lookup). Only reject when
		// the catalog itself doesn't exist.
		if (set_type != CatalogSetPathType::SET_SCHEMA) {
			auto catalog = Catalog::GetCatalogEntry(retriever, path.GetCatalog());
			if (catalog && retriever.Shows(catalog->GetAttached())) {
				continue;
			}
		}
		if (!path.GetCatalog().empty()) {
			// "a.b" can also name a nested schema - give a clearer error in that case
			std::vector<Identifier> nested_path {path.GetCatalog(), path.GetSchema()};
			if (Catalog::FindSchema(retriever, Identifier(), nested_path, OnEntryNotFound::RETURN_NULL).schema) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
				                ERR_MSG(GetSetName(set_type), ": \"", path.ToString(),
				                        "\" is a nested schema - nested schemas cannot be used in the search path"));
			}
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
		                ERR_MSG(GetSetName(set_type), ": No catalog + schema named \"", path.ToString(), "\" found."));
	}
	if (set_type == CatalogSetPathType::SET_SCHEMA) {
		auto &db_manager = DatabaseManager::Get(context);
		if (db_manager.IsReservedName(new_paths[0].GetCatalog())) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG(GetSetName(set_type), " cannot be set to internal schema ",
			                        SQLQuotedIdentifier::ToString(new_paths[0].GetCatalog())));
		}
		auto has_system_schemas = [&](const Identifier &name) {
			auto database = db_manager.GetDatabase(context, name);
			return database && database->GetCatalog().Compatibility() == SqlCompatibility::POSTGRES;
		};
		if (!has_system_schemas(new_paths[0].GetCatalog())) {
			for (auto &home : default_paths) {
				if (has_system_schemas(home.GetCatalog())) {
					new_paths.emplace_back(home.GetCatalog(), "pg_catalog");
					break;
				}
			}
		}
	}
	SetPathsInternal(std::move(new_paths));
	context.BumpBindingGeneration();
}

void CatalogSearchPath::Set(CatalogSearchEntry new_value, CatalogSetPathType set_type) {
	std::vector<CatalogSearchEntry> new_paths {std::move(new_value)};
	Set(std::move(new_paths), set_type);
}

// Resolves the literal "$user" placeholder to the current session user.
// Returns empty when the entry has no schema, or when it is "$user" but no
// session user is set — caller should skip such entries.
static std::string ResolveSchema(ClientContext &context, const CatalogSearchEntry &entry) {
	if (entry.GetSchema().empty()) {
		return {};
	}
	if (entry.GetSchema() == "$user") {
		return context.session_user;
	}
	return entry.GetSchema().GetIdentifierName();
}

static bool IsBuiltinPath(const CatalogSearchEntry &path) {
	return path.GetCatalog() == SYSTEM_CATALOG || path.GetSchema() == "pg_catalog";
}

template <class F>
static void ForEachInLookupOrder(const std::vector<CatalogSearchEntry> &paths, bool builtins_first, bool temporary_first,
                                 F &&visit) {
	if (!builtins_first) {
		for (auto &path : paths) {
			visit(path);
		}
		return;
	}
	const idx_t first = temporary_first ? 1 : 0;
	if (temporary_first) {
		visit(paths[0]);
	}
	for (idx_t i = first; i < paths.size(); i++) {
		if (IsBuiltinPath(paths[i])) {
			visit(paths[i]);
		}
	}
	for (idx_t i = first; i < paths.size(); i++) {
		if (!IsBuiltinPath(paths[i])) {
			visit(paths[i]);
		}
	}
}

std::vector<CatalogSearchEntry> CatalogSearchPath::Get() const {
	std::vector<CatalogSearchEntry> res;
	res.reserve(paths.size());
	ForEachInLookupOrder(paths, builtins_first_order, temporary_first, [&](const CatalogSearchEntry &path) {
		auto resolved = ResolveSchema(context, path);
		if (!resolved.empty()) {
			res.emplace_back(path.GetCatalog(), Identifier(std::move(resolved)));
		}
	});
	return res;
}

std::vector<CatalogSearchEntry> CatalogSearchPath::GetResolvedSetPaths() const {
	std::vector<CatalogSearchEntry> res;
	res.reserve(set_paths.size());
	for (auto &path : set_paths) {
		auto resolved = ResolveSchema(context, path);
		if (resolved.empty()) {
			continue;
		}
		res.emplace_back(path.GetCatalog(), Identifier(std::move(resolved)));
	}
	return res;
}

std::string CatalogSearchPath::SettingValue() const {
	auto current_catalog = DatabaseManager::TryGetDefaultDatabase(context);
	std::vector<CatalogSearchEntry> shown;
	shown.reserve(set_paths.size());
	for (auto &entry : set_paths) {
		if (!entry.GetCatalog().empty() && entry.GetCatalog() != current_catalog) {
			continue;
		}
		shown.emplace_back(Identifier(), entry.GetSchema());
	}
	return CatalogSearchEntry::ListToString(shown);
}

std::optional<Identifier> CatalogSearchPath::GetDefaultSchema(ClientContext &context_p, const Identifier &catalog) const {
	for (auto &path : paths) {
		if (path.GetCatalog() == TEMP_CATALOG) {
			continue;
		}
		if (path.GetCatalog() == catalog) {
			auto resolved = ResolveSchema(context_p, path);
			if (resolved.empty()) {
				continue;
			}
			return Identifier(std::move(resolved));
		}
	}
	auto catalog_entry = Catalog::GetCatalogEntry(context_p, catalog);
	if (catalog_entry) {
		return catalog_entry->GetDefaultSchema();
	}
	return Identifier(DEFAULT_SCHEMA);
}

Identifier CatalogSearchPath::GetDefaultCatalog(const Identifier &schema) const {
	if (DefaultSchemaGenerator::IsDefaultSchema(schema)) {
		// Check attached catalogs first -- they may override system schemas
		// (e.g. SereneDB serves its own pg_catalog/information_schema)
		auto &db_manager = DatabaseManager::Get(context);
		for (auto &path : paths) {
			if (path.GetCatalog().empty() || db_manager.IsReservedName(path.GetCatalog())) {
				continue;
			}
			return path.GetCatalog();
		}
		return Identifier::InvalidCatalog();
	}
	for (auto &path : paths) {
		if (path.GetCatalog() == TEMP_CATALOG) {
			continue;
		}
		auto resolved = ResolveSchema(context, path);
		if (resolved.empty()) {
			continue;
		}
		if (schema == resolved) {
			return path.GetCatalog();
		}
	}
	return Identifier::InvalidCatalog();
}

Identifier CatalogSearchPath::ResolveCatalog(const Identifier &schema) const {
	auto catalog = schema.empty() ? Identifier::InvalidCatalog() : GetDefaultCatalog(schema);
	if (IsInvalidCatalog(catalog)) {
		catalog = GetDefault().GetCatalog();
	}
	if (IsInvalidCatalog(catalog)) {
		catalog = DatabaseManager::GetDefaultDatabase(context);
	}
	return catalog;
}

std::vector<Identifier> CatalogSearchPath::GetCatalogsForSchema(const Identifier &schema) const {
	std::vector<Identifier> catalogs;
	if (DefaultSchemaGenerator::IsDefaultSchema(schema)) {
		// Check attached catalogs first, system catalog as fallback.
		// This lets attached catalogs (e.g. SereneDB) serve pg_catalog/information_schema
		// while keeping DuckDB's versions accessible via explicit system.pg_catalog.*
		auto &db_manager = DatabaseManager::Get(context);
		for (auto &path : paths) {
			if (path.GetCatalog().empty() || db_manager.IsReservedName(path.GetCatalog())) {
				continue;
			}
			catalogs.emplace_back(path.GetCatalog());
		}
	} else {
		catalogs.reserve(paths.size());
		for (auto &path : paths) {
			if (path.GetSchema().empty()) {
				catalogs.push_back(path.GetCatalog());
				continue;
			}
			auto resolved = ResolveSchema(context, path);
			if (resolved.empty()) {
				continue;
			}
			if (schema == resolved) {
				catalogs.push_back(path.GetCatalog());
			}
		}
	}
	return catalogs;
}

std::vector<Identifier> CatalogSearchPath::GetSchemasForCatalog(const Identifier &catalog) const {
	std::vector<Identifier> schemas;
	schemas.reserve(paths.size());
	for (auto &path : paths) {
		if (path.GetCatalog() != catalog) {
			continue;
		}
		auto resolved = ResolveSchema(context, path);
		if (resolved.empty()) {
			continue;
		}
		schemas.emplace_back(std::move(resolved));
	}
	return schemas;
}

std::vector<CatalogSearchEntry> CatalogSearchPath::GetImplicitSearchCatalogs() const {
	// Get the implicit entries that were not already resolved by the precedence flag.
	std::vector<CatalogSearchEntry> catalogs;
	for (auto &path : paths) {
		if (path.GetSchema().empty() && !path.GetCatalog().empty() && !path.DefaultSchemaPrecedence()) {
			catalogs.push_back(path);
		}
	}
	return catalogs;
}

std::vector<CatalogSearchEntry> CatalogSearchPath::GetWithPrecedenceSchemas(ClientContext &context) const {
	std::vector<CatalogSearchEntry> res;
	ForEachInLookupOrder(paths, builtins_first_order, temporary_first, [&](const CatalogSearchEntry &path) {
		// Resolve implicit entries with default_schema_precedence to the catalog's default schema.
		if (!path.GetSchema().empty()) {
			auto resolved = ResolveSchema(context, path);
			if (!resolved.empty()) {
				res.emplace_back(path.GetCatalog(), Identifier(std::move(resolved)));
			}
			return;
		}
		if (path.GetCatalog().empty() || !path.DefaultSchemaPrecedence()) {
			return;
		}
		auto catalog_entry = Catalog::GetCatalogEntry(context, path.GetCatalog());
		if (!catalog_entry) {
			return;
		}
		auto default_schema = catalog_entry->GetDefaultSchema();
		if (default_schema) {
			res.emplace_back(path.GetCatalog(), *default_schema);
		}
	});
	return res;
}

const CatalogSearchEntry &CatalogSearchPath::GetDefault() const {
	for (idx_t i = temporary_first ? 1 : 0; i < paths.size(); i++) {
		if (paths[i].GetCatalog() != TEMP_CATALOG) {
			return paths[i];
		}
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("a search path has no default entry"));
}

CatalogSearchEntry CatalogSearchPath::GetResolvedDefault() const {
	const idx_t first = temporary_first ? 1 : 0;
	D_ASSERT(paths.size() >= set_paths.size() + first + 1);
	// No user-set entries -> no default schema (PG: current_schema is NULL,
	// CREATE without schema prefix errors with "no schema has been selected").
	if (set_paths.empty()) {
		return CatalogSearchEntry(Identifier(), Identifier());
	}
	// Walk the user-set range and return the first entry whose schema resolves
	// AND actually exists in the target catalog. PG falls through to the next
	// search_path entry when "$user" doesn't match a real schema.
	auto user_end = first + set_paths.size();
	const bool can_check_existence = context.transaction.HasActiveTransaction();
	bool skipped_unusable = false;
	for (idx_t i = first; i < user_end; i++) {
		if (paths[i].GetCatalog() == TEMP_CATALOG) {
			continue;
		}
		auto resolved = ResolveSchema(context, paths[i]);
		if (resolved.empty()) {
			continue;
		}
		if (!can_check_existence) {
			return CatalogSearchEntry(paths[i].GetCatalog(), Identifier(std::move(resolved)));
		}
		auto schema = Catalog::GetSchema(NoCheck, context, paths[i].GetCatalog(), Identifier(resolved),
		                                 OnEntryNotFound::RETURN_NULL);
		if (!schema) {
			continue;
		}
		if (Check<AclMode::Usage>(context, Role(context), *schema)) {
			return CatalogSearchEntry(paths[i].GetCatalog(), Identifier(std::move(resolved)));
		}
		skipped_unusable = true;
	}
	if (skipped_unusable) {
		return CatalogSearchEntry(Identifier(), Identifier());
	}
	return GetDefault();
}

static Identifier TemporarySchema(ClientContext &context) {
	if (context.client_data && context.client_data->temporary_objects) {
		if (auto schema = context.client_data->temporary_objects->GetCatalog().GetDefaultSchema()) {
			return *schema;
		}
	}
	return Identifier::DefaultSchema();
}

static bool PostgresDatabase(ClientContext &context, const Identifier &name) {
	if (context.transaction.HasActiveTransaction()) {
		if (auto database = MetaTransaction::Get(context).GetReferencedDatabase(name)) {
			return database->GetCatalog().Compatibility() == SqlCompatibility::POSTGRES;
		}
	}
	auto database = DatabaseManager::Get(context).GetDatabase(name);
	return database && database->GetCatalog().Compatibility() == SqlCompatibility::POSTGRES;
}

void CatalogSearchPath::SetPathsInternal(std::vector<CatalogSearchEntry> new_paths) {
	this->set_paths = std::move(new_paths);
	paths.clear();
	paths.reserve(set_paths.size() + 5);
	const auto temporary = TemporarySchema(context);
	const auto names_temporary = [&](const CatalogSearchEntry &path) {
		return session_objects &&
		       (path.GetCatalog() == TEMP_CATALOG || (temporary != DEFAULT_SCHEMA && path.GetSchema() == temporary));
	};
	temporary_first = session_objects && absl::c_none_of(set_paths, names_temporary);
	if (temporary_first) {
		paths.emplace_back(TEMP_CATALOG, temporary);
	}
	for (auto &path : set_paths) {
		if (names_temporary(path)) {
			paths.emplace_back(TEMP_CATALOG, temporary);
		} else {
			paths.push_back(path);
		}
	}
	paths.emplace_back(INVALID_CATALOG, "pg_catalog");
	if (context.client_data) {
		auto &session_path = *context.client_data->catalog_search_path;
		auto &default_catalog = GetDefault().GetCatalog();
		const bool pg_catalog_named =
		    absl::c_any_of(set_paths, [](const CatalogSearchEntry &path) { return path.GetSchema() == "pg_catalog"; });
		if (&session_path == this) {
			postgres_mode = PostgresDatabase(context, DatabaseManager::TryGetDefaultDatabase(context));
		} else if (IsInvalidCatalog(default_catalog)) {
			postgres_mode = session_path.postgres_mode;
		} else if (!pg_catalog_named) {
			postgres_mode = PostgresDatabase(context, default_catalog);
		}
		builtins_first_order = postgres_mode && !pg_catalog_named;
	}
}

bool CatalogSearchPath::SchemaInSearchPath(ClientContext &context, const Identifier &catalog_name,
                                           const Identifier &schema_name) const {
	for (auto &path : paths) {
		auto resolved = ResolveSchema(context, path);
		if (resolved.empty() || schema_name != resolved) {
			continue;
		}
		bool catalog_matches =
		    path.GetCatalog() == catalog_name ||
		    (IsInvalidCatalog(path.GetCatalog()) && catalog_name == DatabaseManager::TryGetDefaultDatabase(context));
		if (!catalog_matches) {
			continue;
		}
		// PG-compliant: silently-accepted invalid entries (set via SET
		// search_path = 'nonexistent') are effectively ignored — confirm the
		// schema actually exists before reporting it as in the path.
		auto schema_entry = Catalog::GetSchema(context, catalog_name, schema_name, OnEntryNotFound::RETURN_NULL);
		if (schema_entry) {
			return true;
		}
	}
	return false;
}

} // namespace duckdb
