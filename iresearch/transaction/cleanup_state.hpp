//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/cleanup_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/transaction/undo_buffer.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/transaction/commit_state.hpp"

namespace duckdb {

class DataTable;

struct DeleteInfo;
struct UpdateInfo;

class CleanupState {
public:
	explicit CleanupState(DuckTransaction &transaction, VisibilityBound lowest_visibility_bound,
	                      ActiveTransactionState transaction_state);

public:
	void CleanupEntry(UndoFlags type, data_ptr_t data);

private:
	//! Lowest active transaction
	VisibilityBound lowest_visibility_bound;
	ActiveTransactionState transaction_state;
	//! While cleaning up, we remove data from any delta indexes we added data to during the commit
	IndexDataRemover index_data_remover;

private:
	void CleanupDelete(DeleteInfo &info);
	void CleanupUpdate(UpdateInfo &info);
};

} // namespace duckdb
