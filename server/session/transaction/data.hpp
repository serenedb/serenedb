//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/transaction_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/basics.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

inline bool IsCommitted(transaction_t timestamp) {
	return timestamp <= MAX_COMMIT_ID;
}

//! What a transaction sees: everything before its exclusive bound, plus its own writes.
struct SnapshotView {
	SnapshotView(transaction_t transaction_id_p, VisibilityBound visibility_bound_p)
	    : transaction_id(transaction_id_p), visibility_bound(visibility_bound_p) {
	}

	//! The reading transaction, so that its own writes are visible to it
	transaction_t transaction_id;
	//! Exclusive: timestamps below it are visible
	VisibilityBound visibility_bound;

	//! Below the bound, or written by this transaction
	bool Sees(transaction_t timestamp) const {
		return timestamp < visibility_bound || timestamp == transaction_id;
	}
};

} // namespace duckdb
