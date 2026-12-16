#include "iresearch/transaction/meta_transaction.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/transaction/transaction_manager.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/secret/secret_storage.hpp"
#include <mutex>

namespace duckdb {

MetaTransaction::MetaTransaction(ClientContext &context_p, timestamp_t start_timestamp_p,
                                 transaction_t transaction_id_p)
    : context(context_p), start_timestamp(start_timestamp_p), global_transaction_id(transaction_id_p),
      transaction_validity(*context_p.db, ValidChecker::Scope::TRANSACTION), active_query(MAXIMUM_QUERY_ID),
      modified_database(nullptr), is_read_only(false),
      used_databases(0, IdentifierHashFunction(DatabaseManager::Get(context_p).CaseSensitiveNames()),
                     IdentifierEquality(DatabaseManager::Get(context_p).CaseSensitiveNames())) {
}

MetaTransaction::~MetaTransaction() = default;

MetaTransaction &MetaTransaction::Get(ClientContext &context) {
	return context.transaction.ActiveTransaction();
}

ValidChecker &ValidChecker::Get(MetaTransaction &transaction) {
	return transaction.transaction_validity;
}

void MetaTransaction::RefreshStartTime() {
	std::vector<std::pair<std::reference_wrapper<AttachedDatabase>, std::reference_wrapper<Transaction>>> to_refresh;
	{
		absl::MutexLock guard(lock);
		for (auto &db : all_transactions) {
			auto entry = transactions.find(db.get());
			if (entry == transactions.end()) {
				continue;
			}
			to_refresh.emplace_back(db, entry->second.transaction);
		}
	}
	for (auto &entry : to_refresh) {
		entry.first.get().GetTransactionManager().RefreshStartTime(entry.second.get());
	}
}

Transaction &Transaction::Get(ClientContext &context, AttachedDatabase &db) {
	auto &meta_transaction = MetaTransaction::Get(context);
	return meta_transaction.GetTransaction(db);
}

#ifdef DEBUG
static void VerifyAllTransactionsUnique(AttachedDatabase &db, std::vector<std::reference_wrapper<AttachedDatabase>> &all_transactions) {
	for (auto &tx : all_transactions) {
		if (RefersToSameObject(db, tx.get())) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Database is already present in all_transactions"));
		}
	}
}
#endif

optional_ptr<Transaction> MetaTransaction::TryGetTransaction(AttachedDatabase &db) {
	absl::MutexLock guard(lock);
	auto entry = transactions.find(db);
	if (entry == transactions.end()) {
		return nullptr;
	} else {
		return &entry->second.transaction;
	}
}

Transaction &MetaTransaction::GetTransaction(AttachedDatabase &db) {
	if (ValidChecker::IsInvalidated(db)) {
		throw IOException("%s", ValidChecker::InvalidatedMessage(db));
	}
	{
		absl::MutexLock guard(lock);
		auto entry = transactions.find(db);
		if (entry != transactions.end()) {
			D_ASSERT(entry->second.transaction.active_query == active_query);
			return entry->second.transaction;
		}
	}
	auto &new_transaction = db.GetTransactionManager().StartTransaction(context);
	new_transaction.active_query = active_query.load();
	std::unique_lock<absl::Mutex> guard(lock);
	auto existing = transactions.find(db);
	if (existing != transactions.end()) {
		auto &transaction = existing->second.transaction;
		guard.unlock();
		db.GetTransactionManager().RollbackTransaction(new_transaction);
		return transaction;
	}
#ifdef DEBUG
	VerifyAllTransactionsUnique(db, all_transactions);
#endif
	// Rollback looks every entry of all_transactions up in transactions, so the two must not get out of sync:
	// reserve first, then insert, so that a failing allocation happens before either is modified and the
	// push_back that follows cannot allocate.
	all_transactions.reserve(all_transactions.size() + 1);
	transactions.emplace(db, TransactionReference(new_transaction));
	all_transactions.push_back(db);
	auto shared_db = db.shared_from_this();
	UseDatabase(shared_db);

	return new_transaction;
}

void MetaTransaction::SetReadOnly() {
	if (modified_database) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Cannot set MetaTransaction to read only - modifications have already been made"));
	}
	this->is_read_only = true;
}

bool MetaTransaction::IsReadOnly() const {
	return is_read_only;
}

Transaction &Transaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog.GetAttached());
}

ErrorData MetaTransaction::Commit() {
	ErrorData error;
#ifdef DEBUG
	reference_set_t<AttachedDatabase> committed_tx;
#endif
	// commit transactions in reverse order
	for (idx_t i = all_transactions.size(); i > 0; i--) {
		auto &db = all_transactions[i - 1].get();
		auto entry = transactions.find(db);
		if (entry == transactions.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Could not find transaction corresponding to database in MetaTransaction"));
		}

#ifdef DEBUG
		auto already_committed = committed_tx.insert(db).second == false;
		if (already_committed) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("All databases inside all_transactions should be unique, invariant broken!"));
		}
#endif

		auto &transaction_manager = db.GetTransactionManager();
		auto &transaction_ref = entry->second;
		if (ValidChecker::IsInvalidated(db)) {
			error.Merge(ErrorData(IOException("%s", ValidChecker::InvalidatedMessage(db))));
			continue;
		}
		if (transaction_ref.state != TransactionState::UNCOMMITTED) {
			continue;
		}
		auto &transaction = transaction_ref.transaction;
		try {
			if (!error.HasError()) {
				// Commit the transaction.
				error = transaction_manager.CommitTransaction(context, transaction);
				transaction_ref.state = error.HasError() ? TransactionState::ROLLED_BACK : TransactionState::COMMITTED;
			} else {
				// Rollback due to previous error.
				transaction_manager.RollbackTransaction(transaction);
				transaction_ref.state = TransactionState::ROLLED_BACK;
			}
		} catch (std::exception &ex) {
			error.Merge(ErrorData(ex));
			transaction_ref.state = TransactionState::ROLLED_BACK;
		}
	}
	return error;
}

void MetaTransaction::Rollback() {
	// Rollback all transactions in reverse order.
	ErrorData error;
	for (idx_t i = all_transactions.size(); i > 0; i--) {
		auto &db = all_transactions[i - 1].get();
		auto &transaction_manager = db.GetTransactionManager();
		auto entry = transactions.find(db);
		D_ASSERT(entry != transactions.end());
		auto &transaction_ref = entry->second;
		if (ValidChecker::IsInvalidated(db)) {
			error.Merge(ErrorData(IOException("%s", ValidChecker::InvalidatedMessage(db))));
			continue;
		}
		if (transaction_ref.state != TransactionState::UNCOMMITTED) {
			continue;
		}
		try {
			auto &transaction = transaction_ref.transaction;
			transaction_manager.RollbackTransaction(transaction);
		} catch (std::exception &ex) {
			error.Merge(ErrorData(ex));
		}
		transaction_ref.state = TransactionState::ROLLED_BACK;
	}
	if (error.HasError()) {
		error.Throw();
	}
}

void MetaTransaction::Finalize() {
	// Try to checkpoint any attached databases potentially still held by this transaction.
	for (auto &database : referenced_databases) {
		// If the use count is down to one, then we already detached the database.
		// That means new transactions can no longer obtain a shared pointer to it.
		AttachedDatabase::InvokeCloseIfLastReference(database.second, context);
	}
}

idx_t MetaTransaction::GetActiveQuery() {
	return active_query;
}

void MetaTransaction::SetActiveQuery(transaction_t query_number) {
	absl::MutexLock guard(lock);
	active_query = query_number;
	statement_databases.clear();
	for (auto &entry : transactions) {
		entry.second.transaction.active_query = query_number;
	}
}

optional_ptr<AttachedDatabase> MetaTransaction::GetReferencedDatabase(const Identifier &name) {
	absl::MutexLock guard(referenced_database_lock);
	auto entry = used_databases.find(name);
	if (entry != used_databases.end()) {
		return entry->second.get();
	}
	return nullptr;
}

void MetaTransaction::DetachDatabase(AttachedDatabase &database) {
	absl::MutexLock guard(referenced_database_lock);
	used_databases.erase(database.GetName());
}

AttachedDatabase &MetaTransaction::UseDatabase(std::shared_ptr<AttachedDatabase> &database) {
	auto &db_ref = *database;
	absl::MutexLock guard(referenced_database_lock);
	auto entry = referenced_databases.find(db_ref);
	if (entry == referenced_databases.end()) {
		used_databases.emplace(db_ref.GetName(), db_ref);
		referenced_databases.emplace(std::reference_wrapper<AttachedDatabase>(db_ref), database);
	}
	return db_ref;
}

std::vector<std::shared_ptr<AttachedDatabase>> &MetaTransaction::GetStatementDatabases(ClientContext &context) {
	absl::MutexLock guard(lock);
	if (statement_databases.empty()) {
		statement_databases = DatabaseManager::Get(context).GetDatabases(context);
	}
	return statement_databases;
}

void MetaTransaction::ModifyDatabase(AttachedDatabase &db, DatabaseModificationType modification) {
	if (IsReadOnly()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
		                ERR_MSG("Cannot write to database ", SQLQuotedIdentifier::ToString(db.GetName()),
		                        " - transaction is launched in read-only mode"));
	}
	auto &transaction = GetTransaction(db);
	if (transaction.IsReadOnly()) {
		transaction.SetReadWrite();
	}
	transaction.SetModifications(modification);
	if (db.IsSystem() || db.IsTemporary()) {
		// we can always modify the system and temp databases
		return;
	}
	if (!modified_database) {
		modified_database = &db;
		return;
	}
	if (&db != modified_database.get() && !(db.GetTransactionManager().CommitsAcrossDatabases() &&
	                                        modified_database->GetTransactionManager().CommitsAcrossDatabases())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Attempting to write to database ", SQLQuotedIdentifier::ToString(db.GetName()),
		                        " in a transaction that has already modified database ",
		                        SQLQuotedIdentifier::ToString(modified_database->GetName()),
		                        " - a single transaction can only write to a single attached database."));
	}
}

} // namespace duckdb
