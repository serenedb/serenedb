//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/database_connector/attached.hpp"

#include <memory>
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include <absl/base/thread_annotations.h>
#include <mutex>

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/enums/access_mode.hpp"
#include "iresearch/postgres/postgres_aws.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/storage/postgres_schema_set.hpp"
#include "iresearch/postgres/storage/postgres_connection_pool.hpp"
#include "iresearch/postgres/storage/postgres_secret_storage.hpp"

namespace duckdb {
class PostgresCatalog;
class PostgresSchemaEntry;

class PostgresCatalog : public Catalog {
public:
	explicit PostgresCatalog(ClientContext &ctx, AttachedDatabase &db_p, std::string attach_path, std::string credentials,
	                         AccessMode access_mode, std::vector<std::string> schemas_to_load,
	                         PostgresIsolationLevel isolation_level, const std::string &secret_name,
	                         SecretStorageTable secret_storage_table_p, PostgresTextProtocolMode text_protocol_mode,
	                         PostgresRemoteMode remote_mode, std::string connect_display = {});
	~PostgresCatalog();

	std::string attach_path;
	std::string credentials;
	AccessMode access_mode;
	PostgresIsolationLevel isolation_level;
	PostgresTextProtocolMode text_protocol_mode;
	PostgresRemoteMode remote_mode;

public:
	void Initialize(bool load_builtin) override;
	std::string GetCatalogType() override {
		return "postgres";
	}
	std::optional<Identifier> GetDefaultSchema() const override {
		return default_schema.empty() ? Identifier("public") : default_schema;
	}

	std::string GetConnectionString();

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;

	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;

	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner, LogicalMergeInto &op,
	                                PhysicalOperator &plan) override;

	std::unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                            std::unique_ptr<LogicalOperator> plan) override;

	DatabaseSize GetDatabaseSize(ClientContext &context) override;

	PostgresVersion GetPostgresVersion() const {
		return version;
	}

	//! Resolve whether scans against this database must use the text protocol instead of the binary COPY
	//! protocol. This is the single place where that decision is made for an attached database, so every
	//! scan path (table scans, postgres_query/CONNECT, ...) agrees. `setting_value` is the value of the
	//! `pg_use_text_protocol` setting, which acts as the default when the mode is AUTO.
	bool UseTextProtocol(bool setting_value) const {
		switch (text_protocol_mode) {
		case PostgresTextProtocolMode::TEXT:
			return true;
		case PostgresTextProtocolMode::BINARY:
			return false;
		default:
			// Redshift does not support the binary COPY protocol
			return setting_value || version.type_v == PostgresInstanceType::REDSHIFT;
		}
	}

	//! Label all postgres scans in the sub-tree as requiring materialization
	//! This is used for e.g. insert queries that have both (1) a scan from a postgres table, and (2) a sink into one
	static void MaterializePostgresScans(PhysicalOperator &op);
	static bool IsPostgresScan(const std::string &name);

	//! Whether or not this is an in-memory Postgres database
	bool InMemory() override;
	std::string GetDBPath() override;

	bool Supports(RemoteCapability capability) const override {
		return capability == RemoteCapability::IS_REMOTE || capability == RemoteCapability::CONNECT ||
		       capability == RemoteCapability::APPLY_DEFAULTS || capability == RemoteCapability::UNIQUE_KEYS;
	}
	bool EnforcesUniqueConstraints() const override {
		return false;
	}
	std::unique_ptr<TableRef> RemoteExecute(ClientContext &context, const std::string &sql) override;
	std::string GetConnectDisplay() override;

	PostgresConnectionPool &GetConnectionPool() {
		return *connection_pool;
	}

	std::shared_ptr<PostgresConnectionPool> GetConnectionPoolPtr() {
		return connection_pool;
	}

	static dbconnector::attached::AttachedCatalog Lookup(ClientContext &ctx, const Identifier &name);

	void ClearCache();

	//! Cached postgres_query DESCRIBE results, keyed by the describe SQL
	//! (the statement itself for parameterized queries, whose text is
	//! constant; the schema_query otherwise). A per-batch caller skips the
	//! per-bind PQprepare/PQdescribePrepared round trips; cleared with
	//! ClearCache.
	struct DescribeCacheEntry {
		std::vector<Identifier> names;
		std::vector<LogicalType> types;
		std::vector<PostgresType> postgres_types;
		std::vector<Oid> param_types;
	};
	bool TryGetDescribe(const std::string &key, DescribeCacheEntry &out) {
		absl::MutexLock guard(describe_cache_lock);
		auto it = describe_cache.find(key);
		if (it == describe_cache.end()) {
			return false;
		}
		out = it->second;
		return true;
	}
	void StoreDescribe(const std::string &key, DescribeCacheEntry entry) {
		absl::MutexLock guard(describe_cache_lock);
		describe_cache.emplace(key, std::move(entry));
	}

	//! Whether or not this catalog should search a specific type with the standard priority
	CatalogLookupBehavior CatalogTypeLookupRule(CatalogType type) const override {
		switch (type) {
		case CatalogType::INDEX_ENTRY:
		case CatalogType::TABLE_ENTRY:
		case CatalogType::TYPE_ENTRY:
		case CatalogType::VIEW_ENTRY:
			return CatalogLookupBehavior::STANDARD;
		default:
			// unsupported type (e.g. scalar functions, aggregates, ...)
			return CatalogLookupBehavior::NEVER_LOOKUP;
		}
	}

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;

	void RegisterSecretStorage();

	static std::unique_ptr<SecretEntry> GetSecretEntry(ClientContext &ctx, const std::string &secret_name);
	static std::string CreateConnectionString(optional_ptr<SecretEntry> secret_entry, const std::string &attach_path);

private:
	PostgresVersion version;
	PostgresSchemaSet schemas;
	std::shared_ptr<PostgresConnectionPool> connection_pool;
	absl::Mutex describe_cache_lock;
	irs::containers::NodeHashMap<std::string, DescribeCacheEntry> describe_cache;
	Identifier default_schema;
	SecretStorageTable secret_storage_table;
	//! Overrides what the shell prompt displays for this catalog - see GetConnectDisplay
	std::string connect_display;

	PostgresAwsRdsTokenConfig rds_token_config;
	absl::Mutex rds_token_mutex;
	std::string rds_token ABSL_GUARDED_BY(rds_token_mutex);
	std::chrono::steady_clock::time_point rds_token_last_refreshed ABSL_GUARDED_BY(rds_token_mutex);
	std::string connection_string;
};

} // namespace duckdb
