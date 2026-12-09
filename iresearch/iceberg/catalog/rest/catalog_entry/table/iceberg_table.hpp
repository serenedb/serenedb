#pragma once

#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system_wrapper.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_data.hpp"
#include "iresearch/iceberg/rest_catalog/objects/storage_credential.hpp"
#include "iresearch/iceberg/iceberg_attach.hpp"

namespace duckdb {
class LoadTableCachePublication;
class IcebergTableSchema;
class ParsedExpression;
struct CreateTableInfo;
class IcebergSchemaEntry;
struct IcebergManifestEntry;

struct IRCAPITableCredentials {
	unique_ptr<CreateSecretInput> config;
	vector<CreateSecretInput> storage_credentials;
};

struct IcebergTable {
public:
	IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
	             IcebergTableMetadata metadata);
	IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const string &name,
	             const rest_api_objects::LoadTableResult &load_table_result);
	//! A listing placeholder has no schemas until FillEntry resolves it.
	static shared_ptr<IcebergTable> CreatePlaceholder(IcebergCatalog &catalog, IcebergSchemaEntry &schema,
	                                                  const string &name);

public:
	void LoadCredentials(ClientContext &context) const;
	void LoadCredentials(ClientContext &context, IRCAPITableCredentials table_credentials) const;
	optional_ptr<CatalogEntry> GetLatestSchema();
	idx_t GetIcebergVersion() const;
	optional_ptr<CatalogEntry> GetSchemaVersion(optional_ptr<BoundAtClause> at);
	optional_ptr<CatalogEntry> CreateSchemaVersion(const IcebergTableSchema &table_schema);
	idx_t GetMaxSchemaId();
	idx_t GetNextPartitionSpecId();
	idx_t GetNextPartitionFieldId();
	idx_t GetNextSortOrderId();
	optional<int64_t> GetExistingSpecId(IcebergPartitionSpec &spec);
	optional<int64_t> GetExistingSortOrderId(IcebergSortOrder &sort_order);
	void SetPartitionedBy(IcebergTransaction &transaction, const vector<unique_ptr<ParsedExpression>> &partition_keys,
	                      const IcebergTableSchema &schema);
	void SetSortedBy(IcebergTransaction &transaction, const vector<OrderByNode> &orders,
	                 const IcebergTableSchema &schema, bool first_sort_spec = false);
	//! Build an IcebergPartitionSpec from parsed PARTITIONED BY expressions and a schema.
	static IcebergPartitionSpec BuildPartitionSpec(const vector<unique_ptr<ParsedExpression>> &partition_keys,
	                                               const IcebergTableSchema &schema, int32_t spec_id,
	                                               idx_t base_partition_field_id);
	static IcebergSortOrder BuildSortOrder(ClientContext &context, const vector<OrderByNode> &orders,
	                                       const IcebergTableSchema &schema, int32_t sort_order_id);
	//! Build a sort order from CreateTableInfo::sort_keys (expressions in the current DuckDB parser),
	//! resolving direction and null ordering from the client settings.
	static IcebergSortOrder BuildSortOrder(ClientContext &context,
	                                       const vector<unique_ptr<ParsedExpression>> &sort_keys,
	                                       const IcebergTableSchema &schema, int32_t sort_order_id);
	IRCAPITableCredentials GetVendedCredentials(ClientContext &context) const;
	IRCAPITableCredentials
	GetVendedCredentials(ClientContext &context,
	                     const vector<rest_api_objects::StorageCredential> &storage_credentials) const;
	const string &BaseFilePath() const;
	bool IsRenamed() const;

	IcebergTransactionData &GetOrCreateTransactionData(IcebergTransaction &transaction);

	static string GetTableKey(const IcebergCatalog &catalog, const vector<string> &namespace_items,
	                          const string &table_name);
	string GetTableKey() const;
	IcebergTableMetadata CreateMetadataFromLog(ClientContext &context, timestamp_ms_t transaction_start_ms,
	                                           timestamp_ms_t metadata_cutoff_ms) const;
	// With metadata-log enabled, reconstruct table state at transaction start plus the clock-skew allowance.
	// Otherwise pin and copy the complete catalog state that was resolved for this transaction.
	IcebergTable Copy(IcebergTransaction &iceberg_transaction) const;
	// This copy is used for deletes, where we don't care about valid table state
	IcebergTable Copy() const;
	void InitSchemaVersions();

	bool HasTransactionUpdates() const;
	void InitializeFromLoadTableResult(const rest_api_objects::LoadTableResult &load_table_result,
	                                   optional_ptr<const rest_api_objects::TableMetadata> metadata_override = nullptr);
	//! Initialize from a LoadTableResult, preferring the authoritative metadata file referenced by
	//! 'metadata-location' over the metadata embedded in the catalog response.
	void InitializeFromCatalogResponse(ClientContext &context,
	                                   const rest_api_objects::LoadTableResult &load_table_result);
	void RefreshFromCatalog(ClientContext &context);

public:
	IcebergCatalog &catalog;
	IcebergSchemaEntry &schema;
	string name;
	IcebergTableMetadata table_metadata;
	case_insensitive_map_t<string> config;
	vector<rest_api_objects::StorageCredential> storage_credentials;
	unordered_map<int32_t, unique_ptr<IcebergTableSchemaVersion>> schema_versions;
	// dummy entry to hold existence of a table, but no schema versions
	unique_ptr<IcebergTableSchemaVersion> dummy_entry;
	unique_ptr<IcebergTransactionData> transaction_data;
	//! The cached response this table was initialized from, used as an identity and never dereferenced.
	optional_ptr<const rest_api_objects::LoadTableResult> initialization_source;

private:
	void ApplyRefreshResult(ClientContext &context, IcebergLoadTableResult result,
	                        LoadTableCachePublication &publication);
	void SetLoadTableResult(const rest_api_objects::LoadTableResult &load_table_result);

	//! Unchanged by rename, used to check for a rename
	const string original_name;
};

} // namespace duckdb
