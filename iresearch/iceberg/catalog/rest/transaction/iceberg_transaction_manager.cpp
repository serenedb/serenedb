#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_manager.hpp"
#include "iresearch/main/attached_database.hpp"

namespace duckdb {

IcebergTransactionManager::IcebergTransactionManager(AttachedDatabase &db_p, IcebergCatalog &ic_catalog)
    : TransactionManager(db_p), ic_catalog(ic_catalog) {
}

Transaction &IcebergTransactionManager::StartTransaction(ClientContext &context) {
	auto transaction = std::make_unique<IcebergTransaction>(ic_catalog, *this, context);
	transaction->Start();
	auto &result = *transaction;
	absl::MutexLock l(transaction_lock);
	transactions[result] = std::move(transaction);
	return result;
}

ErrorData IcebergTransactionManager::CommitTransaction(ClientContext &context, Transaction &transaction) {
	auto &ic_transaction = transaction.Cast<IcebergTransaction>();
	try {
		ic_transaction.Commit();
	} catch (std::exception &ex) {
		return ErrorData(ex);
	}
	absl::MutexLock l(transaction_lock);
	transactions.erase(transaction);
	return ErrorData();
}

void IcebergTransactionManager::RollbackTransaction(Transaction &transaction) {
	auto &ic_transaction = transaction.Cast<IcebergTransaction>();
	ic_transaction.Rollback();
	absl::MutexLock l(transaction_lock);
	transactions.erase(transaction);
}

void IcebergTransactionManager::Checkpoint(ClientContext &context, bool force) {
	return;
}

} // namespace duckdb
