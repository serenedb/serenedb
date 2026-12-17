#include "iresearch/execution/operator/schema/physical_detach.hpp"
#include "iresearch/parser/parsed_data/detach_info.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/transaction/meta_transaction.hpp"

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
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
				                ERR_MSG("Cannot detach database ", SQLQuotedIdentifier::ToString(info->name),
				                        " because the current transaction has outstanding work on it - commit or "
				                        "rollback first"));
			}
		}
	}

	db_manager.DetachDatabase(context.client, info->name, info->if_not_found);

	return SourceResultType::FINISHED;
}

} // namespace duckdb
