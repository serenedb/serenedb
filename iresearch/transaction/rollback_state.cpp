#include "iresearch/transaction/rollback_state.hpp"
#include "iresearch/transaction/append_info.hpp"
#include "iresearch/transaction/delete_info.hpp"
#include "iresearch/transaction/update_info.hpp"

#include "iresearch/storage/table/chunk_info.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/duck_table_entry.hpp"
#include "iresearch/catalog/catalog_set.hpp"
#include "iresearch/transaction/duck_transaction.hpp"
#include "iresearch/storage/data_table.hpp"
#include "iresearch/storage/table/update_segment.hpp"
#include "iresearch/storage/table/row_version_manager.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/database_manager.hpp"

namespace duckdb {

RollbackState::RollbackState(DuckTransaction &transaction_p) : transaction(transaction_p) {
}

void RollbackState::RollbackEntry(UndoFlags type, data_ptr_t data) {
	switch (type) {
	case UndoFlags::CATALOG_ENTRY: {
		// Load and undo the catalog entry.
		auto catalog_entry = Load<CatalogEntry *>(data);
		D_ASSERT(catalog_entry->set);
		auto view = transaction.GetSnapshotView();
		CatalogTransaction catalog_transaction(catalog_entry->ParentCatalog().GetDatabase(), view.transaction_id,
		                                       view.visibility_bound);
		catalog_entry->set->Undo(catalog_transaction, *catalog_entry);
		break;
	}
	case UndoFlags::INSERT_TUPLE: {
		auto info = reinterpret_cast<AppendInfo *>(data);
		// revert the append in the base table
		info->table->GetStorage().RevertAppend(transaction, info->start_row, info->count);
		break;
	}
	case UndoFlags::DELETE_TUPLE: {
		auto info = reinterpret_cast<DeleteInfo *>(data);
		// reset the deleted flag on rollback
		info->version_info->CommitDelete(info->vector_idx, NOT_DELETED_ID, *info);
		break;
	}
	case UndoFlags::UPDATE_TUPLE: {
		auto info = reinterpret_cast<UpdateInfo *>(data);
		info->segment->RollbackUpdate(*info);
		break;
	}
	case UndoFlags::ATTACHED_DATABASE: {
		auto db = Load<AttachedDatabase *>(data);
		DatabaseManager::Get(db->GetDatabase()).RollbackAttach(transaction.context.lock(), *db);
		break;
	}
	case UndoFlags::SEQUENCE_VALUE:
		break;
	default: // LCOV_EXCL_START
		D_ASSERT(type == UndoFlags::EMPTY_ENTRY);
		break;
	} // LCOV_EXCL_STOP
}

} // namespace duckdb
