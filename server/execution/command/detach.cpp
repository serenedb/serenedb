#include "server/execution/command/detach.hpp"
#include "server/parser/parsed_data/detach_info.hpp"
#include "server/catalog/catalog.hpp"
#include "iresearch/utils/error/transaction_exception.hpp"
#include "server/database/manager.hpp"
#include "server/database/attached_database.hpp"
#include "server/database/database.hpp"
#include "server/catalog/storage_extension.hpp"
#include "server/session/transaction/meta.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalDetach::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &db_manager = DatabaseManager::Get(context.client);

	// Reject detach if the current transaction already has outstanding work on the database.
	{
		auto attached_db = db_manager.GetDatabase(info->name);
		if (attached_db) {
			auto &meta_transaction = MetaTransaction::Get(context.client);
			if (meta_transaction.TryGetTransaction(*attached_db)) {
				throw TransactionException("Cannot detach database %s because the current transaction has outstanding "
				                           "work on it - commit or rollback first",
				                           info->name);
			}
		}
	}

	db_manager.DetachDatabase(context.client, info->name, info->if_not_found);

	return SourceResultType::FINISHED;
}

} // namespace duckdb
