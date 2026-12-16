#include "iresearch/transaction/transaction_manager.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

TransactionManager::TransactionManager(AttachedDatabase &db) : db(db) {
}

TransactionManager::~TransactionManager() {
}

void TransactionManager::PushAttach(Transaction &transaction, AttachedDatabase &attached_db) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("This transaction manager cannot attach databases"));
}

} // namespace duckdb
