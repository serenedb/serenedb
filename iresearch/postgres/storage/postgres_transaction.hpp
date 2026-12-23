//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/transaction/transaction.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include <absl/synchronization/mutex.h>
#include <optional>
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/storage/postgres_connection_pool.hpp"
#include "iresearch/utils/blocking_once.hpp"

namespace duckdb {
class PostgresCatalog;
class PostgresCatalogSet;
class PostgresSchemaEntry;
class PostgresTableEntry;

enum class PostgresTransactionState { TRANSACTION_NOT_YET_STARTED, TRANSACTION_STARTED, TRANSACTION_FINISHED };

class PostgresTransaction : public Transaction {
public:
	PostgresTransaction(PostgresCatalog &postgres_catalog, TransactionManager &manager, ClientContext &context);
	~PostgresTransaction() override;

	void Start();
	void Commit();
	void Rollback();

	PostgresConnection &GetConnectionWithoutTransaction();
	PostgresConnection &GetConnection();
	void AcquireConnection();
	PostgresPoolConnection TakeConnection();
	optional_ptr<ClientContext> GetContext();

	std::unique_ptr<PostgresResult> Query(const std::string &query, const PostgresParameters &params = PostgresParameters());
	std::unique_ptr<PostgresResult> QueryWithoutTransaction(const std::string &query,
	                                                   const PostgresParameters &params = PostgresParameters());
	std::vector<std::unique_ptr<PostgresResult>> ExecuteQueries(ClientContext &context, const std::string &queries);
	static PostgresTransaction &Get(ClientContext &context, Catalog &catalog);
	static std::string GetBeginTransactionQuery(PostgresIsolationLevel isolation_level, AccessMode access_mode);

	optional_ptr<CatalogEntry> ReferenceEntry(std::shared_ptr<CatalogEntry> &entry);

	std::string GetTemporarySchema();

	PostgresTransactionState GetTransactionState() const {
		return transaction_state;
	}
	PostgresIsolationLevel GetIsolationLevel() const {
		return isolation_level;
	}
	AccessMode GetAccessMode() const {
		return access_mode;
	}
	const std::string &GetExportedSnapshot();
	void StageCatalogChange(PostgresCatalogSet &catalog_set, std::optional<std::string> signature = std::nullopt);

private:
	PostgresCatalog &postgres_catalog;
	irs::BlockingOnce acquired;
	PostgresPoolConnection connection;
	PostgresTransactionState transaction_state;
	AccessMode access_mode;
	PostgresIsolationLevel isolation_level;
	std::string temporary_schema;
	irs::BlockingOnce exported;
	std::string exported_snapshot;
	absl::Mutex referenced_entries_lock;
	reference_map_t<CatalogEntry, std::shared_ptr<CatalogEntry>> referenced_entries;
	struct CatalogChange {
		PostgresCatalogSet &set;
		std::optional<std::string> signature;
	};
	absl::Mutex changes_lock;
	std::vector<CatalogChange> pending_changes;
	std::vector<CatalogChange> TakeCatalogChanges();
	void DiscardCatalogChanges();

private:
	//! Retrieves the connection **without** starting a transaction if none is active
	PostgresConnection &GetConnectionRaw();

	std::string GetBeginTransactionQuery();
};

} // namespace duckdb
