//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/meta_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/main/valid_checker.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/external_resources_manager.hpp"

namespace duckdb {
class AttachedDatabase;
class ClientContext;
class SecretManager;
class SecretStorage;
struct DatabaseModificationType;
class Transaction;

enum class TransactionState { UNCOMMITTED, COMMITTED, ROLLED_BACK };

struct TransactionReference {
	explicit TransactionReference(Transaction &transaction_p)
	    : state(TransactionState::UNCOMMITTED), transaction(transaction_p) {
	}

	TransactionState state;
	Transaction &transaction;
};

//! The MetaTransaction manages multiple transactions for different attached databases
class MetaTransaction {
public:
	DUCKDB_API MetaTransaction(ClientContext &context, timestamp_t start_timestamp,
	                           transaction_t global_transaction_id);
	DUCKDB_API ~MetaTransaction();

	ClientContext &context;
	//! The timestamp when the transaction started
	timestamp_t start_timestamp;
	//! The global identifier of the transaction
	transaction_t global_transaction_id;
	//! The validity checker of the transaction
	ValidChecker transaction_validity;
	//! The active query number
	std::atomic<transaction_t> active_query;

public:
	DUCKDB_API static MetaTransaction &Get(ClientContext &context);
	timestamp_t GetCurrentTransactionStartTimestamp() const {
		return start_timestamp;
	}

	Transaction &GetTransaction(AttachedDatabase &db);
	optional_ptr<Transaction> TryGetTransaction(AttachedDatabase &db);

	ErrorData Commit();
	void Rollback();
	// Finalize the transaction after a COMMIT of ROLLBACK.
	void Finalize();

	idx_t GetActiveQuery();
	void SetActiveQuery(transaction_t query_number);

	void SetReadOnly();
	bool IsReadOnly() const;
	void ModifyDatabase(AttachedDatabase &db, DatabaseModificationType modification);
	optional_ptr<AttachedDatabase> ModifiedDatabase() {
		return modified_database;
	}
	const std::vector<std::reference_wrapper<AttachedDatabase>> &OpenedTransactions() const {
		return all_transactions;
	}
	//! Refresh read visibility of all opened (writeless) transactions to the
	//! present - statement-level snapshots for READ COMMITTED semantics.
	void RefreshStartTime();
	optional_ptr<AttachedDatabase> GetReferencedDatabase(const Identifier &name);
	AttachedDatabase &UseDatabase(std::shared_ptr<AttachedDatabase> &database);
	void DetachDatabase(AttachedDatabase &database);
	bool HoldsDatabase(AttachedDatabase &database);
	void DestroyAtEnd(std::unique_ptr<ResourceDeleter> deleter);
	std::vector<std::shared_ptr<AttachedDatabase>> &GetStatementDatabases(ClientContext &context);

private:
	friend class SecretManager;

	//! Lock to prevent all_transactions and transactions from getting out of sync.
	absl::Mutex lock;
	//! The set of active transactions for each database.
	reference_map_t<AttachedDatabase, TransactionReference> transactions;
	//! The set of referenced databases in invocation order.
	std::vector<std::reference_wrapper<AttachedDatabase>> all_transactions;
	//! The database we are modifying. We can only modify one database per meta transaction.
	optional_ptr<AttachedDatabase> modified_database;
	//! Whether the meta transaction is marked as read only.
	bool is_read_only;
	//! Lock for referenced_databases.
	absl::Mutex referenced_database_lock;
	//! The set of used (referenced) databases.
	reference_map_t<AttachedDatabase, std::shared_ptr<AttachedDatabase>> referenced_databases;
	//! Map of name -> database for databases that are in-use by this transaction.
	identifier_map_t<std::reference_wrapper<AttachedDatabase>> used_databases;
	//! Secrets that only live for the duration of this transaction.
	std::unique_ptr<SecretStorage> transaction_secret_storage;
	//! Attached-database set frozen for the current statement, so repeated catalog
	//! enumerations see one stable, pinned set even under concurrent ATTACH/DETACH.
	//! Reset at each statement boundary in SetActiveQuery, lazy initialization.
	std::vector<std::shared_ptr<AttachedDatabase>> statement_databases;
	std::vector<std::unique_ptr<ResourceDeleter>> deleters;
};

} // namespace duckdb
