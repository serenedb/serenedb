#include "iresearch/transaction/transaction.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/transaction/transaction_manager.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

Transaction::Transaction(TransactionManager &manager_p, ClientContext &context_p)
    : manager(manager_p), context(context_p.shared_from_this()), active_query(MAXIMUM_QUERY_ID), is_read_only(true) {
}

Transaction::~Transaction() = default;

bool Transaction::IsReadOnly() {
	return is_read_only;
}

void Transaction::SetReadWrite() {
	D_ASSERT(is_read_only);
	is_read_only = false;
}

void Transaction::SetModifications(DatabaseModificationType type) {
}

} // namespace duckdb
