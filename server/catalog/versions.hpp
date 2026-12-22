//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_versions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/catalog/entry.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/session/transaction/data.hpp"

namespace duckdb {

class CatalogVersions {
public:
	optional_ptr<CatalogEntry> GetVisible(const SnapshotView &view) const;
	optional_ptr<CatalogEntry> GetCommitted() const;
	bool HasPending() const;

	void Install(CatalogEntry &version);
	void Commit(CatalogEntry &version);
	void Rollback(CatalogEntry &version);
	void Forget(CatalogEntry &version);

private:
	std::atomic<CatalogEntry *> committed {nullptr};
	std::atomic<CatalogEntry *> pending {nullptr};
	std::atomic<transaction_t> pending_transaction {MAX_TRANSACTION_ID};
};

} // namespace duckdb
