#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"

#include "iresearch/storage/database_size.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/planner/operator/logical_create_table.hpp"
#include "iresearch/common/exception.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_utils.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"
#include "iresearch/iceberg/rest_catalog/objects/catalog_config.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

namespace duckdb {

LoadTableCachePublication::~LoadTableCachePublication() {
	if (cache) {
		cache->Release(*this);
	}
}

bool LoadTableCachePublication::TryPublish(std::unique_ptr<const rest_api_objects::LoadTableResult> result) {
	return cache->TryPublish(*this, std::move(result));
}

std::unique_ptr<LoadTableCachePublication> LoadTableResultCache::BeginLoad(const std::string &table_key) {
	auto publication = std::unique_ptr<LoadTableCachePublication>(new LoadTableCachePublication(table_key));
	absl::MutexLock guard(lock);
	auto &pending = pending_loads[table_key];
	pending.latest = publication.get();
	pending.count++;
	publication->cache = this;
	return publication;
}

void LoadTableResultCache::Release(LoadTableCachePublication &publication) {
	absl::MutexLock guard(lock);
	auto it = pending_loads.find(publication.table_key);
	D_ASSERT(it != pending_loads.end() && it->second.count > 0);
	it->second.count--;
	if (it->second.count == 0) {
		pending_loads.erase(it);
	} else if (it->second.latest.get() == &publication) {
		it->second.latest = nullptr;
	}
}

void LoadTableResultCache::InvalidateLoads(const std::string &table_key) {
	auto it = pending_loads.find(table_key);
	if (it != pending_loads.end()) {
		it->second.latest = nullptr;
	}
}

bool LoadTableResultCache::TryPublish(LoadTableCachePublication &publication,
                                      std::unique_ptr<const rest_api_objects::LoadTableResult> result) {
	absl::MutexLock guard(lock);
	auto it = pending_loads.find(publication.table_key);
	if (it == pending_loads.end() || it->second.latest.get() != &publication) {
		return false;
	}
	Store(publication.table_key, std::move(result));
	it->second.latest = nullptr;
	return true;
}

void LoadTableResultCache::SetOrOverwrite(const std::string &table_key,
                                          std::unique_ptr<const rest_api_objects::LoadTableResult> result) {
	absl::MutexLock guard(lock);
	InvalidateLoads(table_key);
	Store(table_key, std::move(result));
}

void LoadTableResultCache::Store(const std::string &table_key, std::unique_ptr<const rest_api_objects::LoadTableResult> result) {
	// With staleness disabled, retain the payload for identity-based invalidation but expire it immediately.
	std::chrono::system_clock::time_point expires_at;
	if (attach_options.max_table_staleness_micros.IsValid()) {
		expires_at =
		    std::chrono::system_clock::now() + std::chrono::microseconds(attach_options.max_table_staleness_micros.GetIndex());
	} else {
		expires_at = std::chrono::system_clock::time_point::min();
	}
	auto epoch_micros = timestamp_t(std::chrono::duration_cast<std::chrono::microseconds>(expires_at.time_since_epoch()).count());
	auto expire_timestamp_ms = timestamp_ms_t(Timestamp::GetEpochMs(epoch_micros));
	tables.erase(table_key);
	tables.emplace(table_key, MetadataCacheValue(expire_timestamp_ms, std::move(result)));
}

void LoadTableResultCache::Evict(const std::string &table_key) {
	absl::MutexLock guard(lock);
	InvalidateLoads(table_key);
	tables.erase(table_key);
}

void LoadTableResultCache::EvictIfCurrent(const IcebergTable &table) {
	absl::MutexLock guard(lock);
	// Even without a matching cached payload, a pre-write fetch must not repopulate the cache.
	InvalidateLoads(table.GetTableKey());
	auto it = tables.find(table.GetTableKey());
	if (it == tables.end()) {
		return;
	}
	if (it->second.load_table_result.get() != table.initialization_source.get()) {
		return;
	}
	tables.erase(it);
}

IcebergCatalog::IcebergCatalog(AttachedDatabase &db_p, AccessMode access_mode,
                               std::unique_ptr<IcebergAuthorization> auth_handler, IcebergAttachOptions &attach_options_p,
                               const std::optional<Identifier> &default_schema)
    : Catalog(db_p), access_mode(access_mode), auth_handler(std::move(auth_handler)),
      base_uri(attach_options_p.catalog_uri), version("v1"), attach_options(attach_options_p),
      default_schema(default_schema), warehouse(attach_options.warehouse), schemas(*this),
      table_request_cache(attach_options) {
}

IcebergCatalog::~IcebergCatalog() = default;

//===--------------------------------------------------------------------===//
// Catalog API
//===--------------------------------------------------------------------===//

void IcebergCatalog::Initialize(bool load_builtin) {
}

void IcebergCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	schemas.Scan(context, [&](CatalogEntry &schema) { callback(schema.Cast<IcebergSchemaEntry>()); });
}

optional_ptr<SchemaCatalogEntry> IcebergCatalog::LookupSchema(CatalogTransaction transaction,
                                                              const EntryLookupInfo &schema_lookup,
                                                              OnEntryNotFound if_not_found) {
	auto &schema_name = schema_lookup.GetEntryName();
	auto entry = schemas.GetEntry(transaction.GetContext(), schema_name, if_not_found);
	if (!entry && if_not_found != OnEntryNotFound::RETURN_NULL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA), ERR_MSG("Schema with name \"", schema_name, "\" not found"),
		                CURSOR_POS(schema_lookup.GetErrorContext().query_location));
	}

	return reinterpret_cast<SchemaCatalogEntry *>(entry.get());
}

std::optional<Identifier> IcebergCatalog::GetDefaultSchema() const {
	return default_schema;
}

optional_ptr<CatalogEntry> IcebergCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	optional_ptr<ClientContext> context = transaction.GetContext();
	if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("CREATE OR REPLACE is not supported in Iceberg catalogs. Please use separate Drop and "
		                        "Create Statements"));
	}

	D_ASSERT(context);
	auto &iceberg_transaction = IcebergTransaction::Get(*context, *this);
	auto &schema_name = info.GetQualifiedName().Schema().GetIdentifierName();
	auto created_schema = iceberg_transaction.created_schemas.find(schema_name);
	if (created_schema != iceberg_transaction.created_schemas.end()) {
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			return created_schema->second.get();
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_SCHEMA),
		                ERR_MSG("Schema with name ", SQLQuotedIdentifier::ToString(info.GetQualifiedName().Schema()),
		                        " already exists"));
	}

	// Verify schema existence on the server first
	bool schema_exists = IRCAPI::VerifySchemaExistence(*context, *this, schema_name);

	if (schema_exists) {
		if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			// Schema already exists on the server - get or create a local entry and return it
			auto entry = schemas.GetEntry(*context, schema_name, OnEntryNotFound::RETURN_NULL);
			if (entry) {
				return entry;
			}
			auto new_schema = std::make_shared<IcebergSchemaEntry>(*this, info);
			schemas.AddEntry(schema_name, new_schema);
			iceberg_transaction.schemas[schema_name] = new_schema;
			return new_schema.get();
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_SCHEMA),
		                ERR_MSG("Schema with name ", SQLQuotedIdentifier::ToString(info.GetQualifiedName().Schema()),
		                        " already exists"));
	}

	// Schema does not exist - stage it locally and defer the server creation and catalog publication to commit
	auto new_schema = std::make_shared<IcebergSchemaEntry>(*this, info);
	auto result = new_schema.get();
	iceberg_transaction.created_schemas.emplace(schema_name, std::move(new_schema));
	return result;
}

void IcebergCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	if (info.cascade) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("DROP SCHEMA <schema_name> CASCADE is not supported for Iceberg schemas currently"));
	}

	// Verify schema existence on the server first
	bool schema_exists =
	    IRCAPI::VerifySchemaExistence(context, *this, info.GetQualifiedName().Name().GetIdentifierName());

	if (!schema_exists) {
		if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
			// remove the entry if it exists locally
			// it could have been created during the bind phase.
			GetSchemas().RemoveEntry(info.GetQualifiedName().Name().GetIdentifierName());
			return;
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_SCHEMA),
		                ERR_MSG("Schema with name ", SQLQuotedIdentifier::ToString(info.GetQualifiedName().Name()),
		                        " does not exist"));
	}

	// Schema exists - defer the server deletion to commit
	auto &iceberg_transaction = IcebergTransaction::Get(context, *this);
	iceberg_transaction.deleted_schemas.insert(info.GetQualifiedName().Name().GetIdentifierName());
}

std::unique_ptr<LogicalOperator> IcebergCatalog::BindCreateIndex(Binder &binder, CreateStatement &stmt,
                                                            TableCatalogEntry &table,
                                                            std::unique_ptr<LogicalOperator> plan) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("IcebergCatalog BindCreateIndex"));
}

bool IcebergCatalog::InMemory() {
	return false;
}

std::string IcebergCatalog::GetDBPath() {
	return warehouse;
}

DatabaseSize IcebergCatalog::GetDatabaseSize(ClientContext &context) {
	DatabaseSize size;
	return size;
}

ErrorData IcebergCatalog::SupportsCreateTable(BoundCreateTableInfo &info) {
	return ErrorData();
}

//===--------------------------------------------------------------------===//
// Iceberg REST Catalog
//===--------------------------------------------------------------------===//

IRCEndpointBuilder IcebergCatalog::GetBaseUrl() const {
	auto url_builder = IRCEndpointBuilder();
	url_builder.SetHost(base_uri);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(version));

	return url_builder;
}

std::unique_ptr<SecretEntry> IcebergCatalog::GetStorageSecret(ClientContext &context, const std::string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);

	case_insensitive_set_t accepted_secret_types {"s3", "aws"};

	if (!secret_name.empty()) {
		auto secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
		if (secret_entry) {
			auto secret_type = secret_entry->secret->GetType();
			if (accepted_secret_types.count(secret_type.GetIdentifierName())) {
				return secret_entry;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
			                ERR_MSG("Found a secret by the name of '", secret_name,
			                        "', but it is not of an accepted type for a 'secret', accepted types are: 's3' or "
			                        "'aws', found ",
			                        SQLQuotedIdentifier::ToString(secret_type)));
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
		                ERR_MSG("No secret by the name of '", secret_name,
		                        "' could be found, consider changing the 'secret'"));
	}

	for (auto &type : accepted_secret_types) {
		if (secret_name.empty()) {
			//! Lookup the default secret for this type
			auto secret_entry =
			    context.db->GetSecretManager().GetSecretByName(transaction, absl::StrCat("__default_", type));
			if (secret_entry) {
				return secret_entry;
			}
		}
		auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, absl::StrCat(type, "://"), type);
		if (secret_match.HasMatch()) {
			return std::move(secret_match.secret_entry);
		}
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("Could not find a valid storage secret (s3 or aws)"));
}

IcebergSchemaSet &IcebergCatalog::GetSchemas() {
	return schemas;
}

std::unique_ptr<SecretEntry> IcebergCatalog::GetIcebergSecret(ClientContext &context, const std::string &secret_name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	std::unique_ptr<SecretEntry> secret_entry = nullptr;
	if (secret_name.empty()) {
		//! Try to find any secret with type 'iceberg'
		auto secret_match = context.db->GetSecretManager().LookupSecret(transaction, "", "iceberg");
		if (!secret_match.HasMatch()) {
			return nullptr;
		}
		secret_entry = std::move(secret_match.secret_entry);
	} else {
		secret_entry = context.db->GetSecretManager().GetSecretByName(transaction, secret_name);
	}
	return secret_entry;
}

void IcebergCatalog::AddDefaultSupportedEndpoints() {
	// insert namespaces based on REST API spec.
	// List namespaces
	supported_urls.insert("GET /v1/{prefix}/namespaces");
	// create namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces");
	// Load metadata for a Namespace
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}");
	// Drop a namespace
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}");
	// set or remove properties on a namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/properties");
	// list all table identifiers
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables");
	// create table in the namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables");
	// get table from the catalog
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// commit updates to a tbale
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// drop table from a catalog
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// Register a table using given metadata file location.
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/register");
	// send metrics report to this endpoint to be processed by the backend
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics");
	// Rename a table from one identifier to another.
	supported_urls.insert("POST /v1/{prefix}/tables/rename");
	// commit updates to multiple tables in an atomic transaction
	supported_urls.insert("POST /v1/{prefix}/transactions/commit");
	// Views aren't in the spec defaults; catalogs that support them advertise via /v1/config
}

void IcebergCatalog::AddS3TablesEndpoints() {
	// insert namespaces based on REST API spec.
	// List namespaces
	supported_urls.insert("GET /v1/{prefix}/namespaces");
	// create namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces");
	// Load metadata for a Namespace
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}");
	// Drop a namespace
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}");
	// list all table identifiers
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables");
	// create table in the namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables");
	// get table from the catalog
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// commit updates to a table
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// drop table from a catalog
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// Rename a table from one identifier to another.
	supported_urls.insert("POST /v1/{prefix}/tables/rename");
	// table exists
	supported_urls.insert("HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// namespace exists
	supported_urls.insert("HEAD /v1/{prefix}/namespaces/{namespace}");
}

void IcebergCatalog::AddGlueEndpoints() {
	// insert namespaces based on REST API spec.
	// List namespaces
	supported_urls.insert("GET /v1/{prefix}/namespaces");
	// create namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces");
	// Load metadata for a Namespace
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}");
	// Drop a namespace
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}");
	// list all table identifiers
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables");
	// create table in the namespace
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables");
	// get table from the catalog
	supported_urls.insert("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// table exists
	supported_urls.insert("HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// commit updates to a table
	supported_urls.insert("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}");
	// drop table from a catalog
	supported_urls.insert("DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}");
}

void IcebergCatalog::ParsePrefix() {
	// save overrides and defaults.
	// See https://iceberg.apache.org/docs/latest/configuration/#catalog-properties for sometimes used catalog
	// properties
	auto default_prefix_it = defaults.find("prefix");
	auto override_prefix_it = overrides.find("prefix");

	const std::string *prefix_property = nullptr;
	if (default_prefix_it != defaults.end()) {
		prefix_property = &default_prefix_it->second;
	}
	// Sometimes the prefix is in the overrides. Prefer the override prefix.
	if (override_prefix_it != overrides.end()) {
		prefix_property = &override_prefix_it->second;
	}
	if (!prefix_property) {
		return;
	}

	auto decoded_prefix = StringUtil::URLDecode(*prefix_property);
	if (attach_options.encode_entire_prefix || !StringUtil::Equals(decoded_prefix, *prefix_property)) {
		prefix.push_back(std::move(decoded_prefix));
	} else if (!decoded_prefix.empty()) {
		prefix = absl::StrSplit(absl::StripSuffix(decoded_prefix, "/"), '/');
	}
}

void IcebergCatalog::ParseNamespaceSeparator() {
	auto default_namespace_separator_it = defaults.find("namespace-separator");
	auto override_namespace_separator_it = overrides.find("namespace-separator");

	const std::string *namespace_separator_property = nullptr;
	if (default_namespace_separator_it != defaults.end()) {
		namespace_separator_property = &default_namespace_separator_it->second;
	}
	// Sometimes the namespace_separator is in the overrides. Prefer the override namespace_separator.
	if (override_namespace_separator_it != overrides.end()) {
		namespace_separator_property = &override_namespace_separator_it->second;
	}
	if (!namespace_separator_property) {
		return;
	}
	namespace_separator = StringUtil::URLDecode(*namespace_separator_property);
}

void IcebergCatalog::GetConfig(ClientContext &context, IcebergEndpointType &endpoint_type) {
	// set the prefix to be empty. To get the config endpoint,
	// we cannot add a default prefix.
	D_ASSERT(prefix.empty());

	// For AWS Glue, ":" means "default account catalog" — omit the warehouse param
	std::string effective_warehouse = warehouse;
	if (endpoint_type == IcebergEndpointType::AWS_GLUE && warehouse == ":") {
		effective_warehouse = "";
	}
	auto catalog_config = IRCAPI::GetCatalogConfig(context, *this, effective_warehouse);
	overrides = catalog_config.overrides;
	defaults = catalog_config.defaults;
	auto uri_override_it = overrides.find("uri");
	if (uri_override_it != overrides.end()) {
		base_uri = uri_override_it->second;
		StringUtil::RTrim(base_uri, "/");
	}
	ParsePrefix();
	ParseNamespaceSeparator();

	if (auto &endpoints = catalog_config.endpoints) {
		for (auto &endpoint : *endpoints) {
			supported_urls.insert(endpoint);
		}
	}
	// should be if s3tables
	if (!catalog_config.endpoints && endpoint_type == IcebergEndpointType::AWS_S3TABLES) {
		supported_urls.clear();
		AddS3TablesEndpoints();
	} else if (!catalog_config.endpoints && endpoint_type == IcebergEndpointType::AWS_GLUE) {
		supported_urls.clear();
		AddGlueEndpoints();
	} else if (!catalog_config.endpoints) {
		AddDefaultSupportedEndpoints();
	}

	if (prefix.empty()) {
		DUCKDB_LOG(context, IcebergLogType, "No prefix found for catalog with warehouse value %s", warehouse);
	}
}

//===--------------------------------------------------------------------===//
// Attach
//===--------------------------------------------------------------------===//

//! Streamlined initialization for recognized catalog types

void IcebergCatalog::SetAttachOptions(const irs::containers::NodeHashMap<std::string, Value> &options) {
	normalized_attach_options = NormalizeIcebergAttachOptions(options);
}

bool IcebergCatalog::HasConflictingAttachOptions(const std::string &path, const AttachOptions &options) {
	//! If the base catalog already considers the path or catalog type to conflict, re-attach.
	if (Catalog::HasConflictingAttachOptions(path, options)) {
		return true;
	}
	//! Otherwise compare the iceberg-specific attach options (URI, credentials, MAX_TABLE_STALENESS, ...)
	//! so that ATTACH OR REPLACE re-runs Attach when any of them changes.
	auto normalized_options = NormalizeIcebergAttachOptions(options.options);
	if (normalized_options.size() != normalized_attach_options.size()) {
		return true;
	}
	for (auto &entry : normalized_options) {
		auto it = normalized_attach_options.find(entry.first);
		if (it == normalized_attach_options.end()) {
			return true;
		}
		if (it->second.type() != entry.second.type() || it->second.ToString() != entry.second.ToString()) {
			return true;
		}
	}
	return false;
}

void IcebergCatalog::VerifyMergeOnRead(const IcebergTableMetadata &metadata, const std::string &table_name,
                                       const std::string &write_mode_property) {
	if (metadata.AllowsMergeOnRead(write_mode_property)) {
		return;
	}
	THROW_SQL_ERROR(
	    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	    ERR_MSG("Only merge-on-read is supported for deletes, updates and merges. Table Property '",
	            write_mode_property, "' is set to '", metadata.GetTableProperty(write_mode_property), "' for table ",
	            table_name,
	            ". You can modify Iceberg table properties with the set_iceberg_table_properties() function, and "
	            "remove them with the remove_iceberg_table_properties() function. You can view Iceberg table "
	            "properties with the iceberg_table_properties() function"));
}

} // namespace duckdb
