
#pragma once

#include "iresearch/transaction/transaction_manager.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"

namespace duckdb {

class IcebergTransactionManager : public TransactionManager {
public:
	IcebergTransactionManager(AttachedDatabase &db_p, IcebergCatalog &ic_catalog);

	Transaction &StartTransaction(ClientContext &context) override;
	ErrorData CommitTransaction(ClientContext &context, Transaction &transaction) override;
	void RollbackTransaction(Transaction &transaction) override;

	void Checkpoint(ClientContext &context, bool force = false) override;

private:
	IcebergCatalog &ic_catalog;
	absl::Mutex transaction_lock;
	reference_map_t<Transaction, std::unique_ptr<IcebergTransaction>> transactions;
};

} // namespace duckdb
