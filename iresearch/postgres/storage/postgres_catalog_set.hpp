//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_catalog_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/transaction/transaction.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include <absl/synchronization/mutex.h>
#include <mutex>
#include <memory>
#include "iresearch/common/thread.hpp"

namespace duckdb {
struct DropInfo;
class PostgresResult;
class PostgresSchemaEntry;
class PostgresTransaction;

class PostgresCatalogSet {
public:
	PostgresCatalogSet(Catalog &catalog, bool is_loaded);

	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, PostgresTransaction &transaction, const std::string &name);
	void DropEntry(PostgresTransaction &transaction, DropInfo &info);
	void Scan(ClientContext &context, PostgresTransaction &transaction,
	          const std::function<void(CatalogEntry &)> &callback);
	virtual optional_ptr<CatalogEntry> CreateEntry(PostgresTransaction &transaction, std::shared_ptr<CatalogEntry> entry);
	void ClearEntries();
	void MarkUnloaded();
	virtual bool SupportReload() const {
		return false;
	}
	virtual optional_ptr<CatalogEntry> ReloadEntry(PostgresTransaction &transaction, const std::string &name);

protected:
	virtual void LoadEntries(ClientContext &context, PostgresTransaction &transaction) = 0;
	//! Empty (default) means staleness is never checked once loaded
	virtual std::string GetStalenessQuery(ClientContext &context) const {
		return {};
	}
	void TryLoadEntries(ClientContext &context, PostgresTransaction &transaction);
	void RefreshStalenessSignature(PostgresTransaction &transaction, bool use_transaction_connection);

private:
	//! Runs LoadEntries + RefreshStalenessSignature, must be called with load_lock held
	void LoadEntriesLocked(ClientContext &context, PostgresTransaction &transaction);
	//! Must be called with load_lock held
	void ClearEntriesLocked();
	//! Returns with entry_lock held
	std::unique_lock<absl::Mutex> LoadEntriesForRead(ClientContext &context, PostgresTransaction &transaction);

protected:
public:
	void PromoteStalenessSignature(std::string signature);

protected:
	Catalog &catalog;

private:
	absl::Mutex entry_lock;
	absl::Mutex load_lock;
	irs::containers::NodeHashMap<std::string, std::shared_ptr<CatalogEntry>> entries;
	case_insensitive_map_t<std::string> entry_map;
	std::atomic<bool> is_loaded;
	std::atomic<std::thread::id> loading_thread;
	std::string staleness_signature;
};

class PostgresInSchemaSet : public PostgresCatalogSet {
public:
	PostgresInSchemaSet(PostgresSchemaEntry &schema, bool is_loaded);

	optional_ptr<CatalogEntry> CreateEntry(PostgresTransaction &transaction, std::shared_ptr<CatalogEntry> entry) override;

protected:
	PostgresSchemaEntry &schema;
};

struct PostgresResultSlice {
	PostgresResultSlice(std::shared_ptr<PostgresResult> result_p, idx_t start, idx_t end)
	    : result(std::move(result_p)), start(start), end(end) {
	}

	PostgresResult &GetResult() {
		return *result;
	}

	std::shared_ptr<PostgresResult> result;
	idx_t start;
	idx_t end;
};

} // namespace duckdb
