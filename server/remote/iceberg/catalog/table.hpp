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
	std::unique_ptr<CreateSecretInput> config;
	std::vector<CreateSecretInput> storage_credentials;
};

struct IcebergTable {
public:
	IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const std::string &name,
	             IcebergTableMetadata metadata);
	IcebergTable(IcebergCatalog &catalog, IcebergSchemaEntry &schema, const std::string &name,
	             const rest_api_objects::LoadTableResult &load_table_result);
	//! A listing placeholder has no schemas until FillEntry resolves it.
	static std::shared_ptr<IcebergTable> CreatePlaceholder(IcebergCatalog &catalog, IcebergSchemaEntry &schema,
	                                                  const std::string &name);

public:
	void LoadCredentials(ClientContext &context) const;
	void LoadCredentials(ClientContext &context, IRCAPITableCredentials table_credentials) const;
	optional_ptr<CatalogEntry> GetLatestSchema();
	optional_ptr<CatalogEntry> GetSchemaVersion(optional_ptr<BoundAtClause> at);
	optional_ptr<CatalogEntry> CreateSchemaVersion(const IcebergTableSchema &table_schema);
	idx_t GetMaxSchemaId();
	idx_t GetNextPartitionSpecId();
	idx_t GetNextPartitionFieldId();
	idx_t GetNextSortOrderId();
	std::optional<int64_t> GetExistingSpecId(IcebergPartitionSpec &spec);
	std::optional<int64_t> GetExistingSortOrderId(IcebergSortOrder &sort_order);
	void SetPartitionedBy(IcebergTransaction &transaction, const std::vector<std::unique_ptr<ParsedExpression>> &partition_keys,
	                      const IcebergTableSchema &schema);
	void SetSortedBy(IcebergTransaction &transaction, const std::vector<OrderByNode> &orders,
	                 const IcebergTableSchema &schema, bool first_sort_spec = false);
	//! Build an IcebergPartitionSpec from parsed PARTITIONED BY expressions and a schema.
	static IcebergPartitionSpec BuildPartitionSpec(const std::vector<std::unique_ptr<ParsedExpression>> &partition_keys,
	                                               const IcebergTableSchema &schema, int32_t spec_id,
	                                               idx_t base_partition_field_id);
	static IcebergSortOrder BuildSortOrder(ClientContext &context, const std::vector<OrderByNode> &orders,
	                                       const IcebergTableSchema &schema, int32_t sort_order_id);
	//! Build a sort order from CreateTableInfo::sort_keys (expressions in the current DuckDB parser),
	//! resolving direction and null ordering from the client settings.
	static IcebergSortOrder BuildSortOrder(ClientContext &context,
	                                       const std::vector<std::unique_ptr<ParsedExpression>> &sort_keys,
	                                       const IcebergTableSchema &schema, int32_t sort_order_id);
	IRCAPITableCredentials GetVendedCredentials(ClientContext &context) const;
	IRCAPITableCredentials
	GetVendedCredentials(ClientContext &context,
	                     const std::vector<rest_api_objects::StorageCredential> &storage_credentials) const;
	bool IsRenamed() const;

	IcebergTransactionData &GetOrCreateTransactionData(IcebergTransaction &transaction);

	static std::string GetTableKey(const IcebergCatalog &catalog, const std::vector<std::string> &namespace_items,
	                          const std::string &table_name);
	std::string GetTableKey() const;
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
	std::string name;
	IcebergTableMetadata table_metadata;
	case_insensitive_map_t<std::string> config;
	std::vector<rest_api_objects::StorageCredential> storage_credentials;
	irs::containers::NodeHashMap<int32_t, std::unique_ptr<IcebergTableSchemaVersion>> schema_versions;
	// dummy entry to hold existence of a table, but no schema versions
	std::unique_ptr<IcebergTableSchemaVersion> dummy_entry;
	std::unique_ptr<IcebergTransactionData> transaction_data;
	//! The cached response this table was initialized from, used as an identity and never dereferenced.
	optional_ptr<const rest_api_objects::LoadTableResult> initialization_source;

private:
	void ApplyRefreshResult(ClientContext &context, IcebergLoadTableResult result,
	                        LoadTableCachePublication &publication);
	void SetLoadTableResult(const rest_api_objects::LoadTableResult &load_table_result);

	//! Unchanged by rename, used to check for a rename
	const std::string original_name;
};

} // namespace duckdb
