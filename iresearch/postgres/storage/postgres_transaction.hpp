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
#include "iresearch/common/mutex.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/storage/postgres_connection_pool.hpp"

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
	optional_ptr<ClientContext> GetContext();

	string GetDSN();
	unique_ptr<PostgresResult> Query(const string &query, const PostgresParameters &params = PostgresParameters());
	unique_ptr<PostgresResult> QueryWithoutTransaction(const string &query,
	                                                   const PostgresParameters &params = PostgresParameters());
	vector<unique_ptr<PostgresResult>> ExecuteQueries(ClientContext &context, const string &queries);
	static PostgresTransaction &Get(ClientContext &context, Catalog &catalog);
	static string GetBeginTransactionQuery(PostgresIsolationLevel isolation_level, AccessMode access_mode);

	optional_ptr<CatalogEntry> ReferenceEntry(shared_ptr<CatalogEntry> &entry);

	string GetTemporarySchema();

	PostgresTransactionState GetTransactionState() const {
		return transaction_state;
	}
	PostgresIsolationLevel GetIsolationLevel() const {
		return isolation_level;
	}
	AccessMode GetAccessMode() const {
		return access_mode;
	}
	const string &GetExportedSnapshot();
	void StageStalenessSignature(PostgresCatalogSet &catalog_set, string signature);

private:
	PostgresPoolConnection connection;
	PostgresTransactionState transaction_state;
	AccessMode access_mode;
	PostgresIsolationLevel isolation_level;
	string temporary_schema;
	string exported_snapshot;
	mutex referenced_entries_lock;
	reference_map_t<CatalogEntry, shared_ptr<CatalogEntry>> referenced_entries;
	mutex pending_signatures_lock;
	vector<pair<reference<PostgresCatalogSet>, string>> pending_signatures;

private:
	//! Retrieves the connection **without** starting a transaction if none is active
	PostgresConnection &GetConnectionRaw();

	string GetBeginTransactionQuery();
};

} // namespace duckdb
