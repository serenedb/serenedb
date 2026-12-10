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
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/shared_ptr.hpp"
#include "iresearch/common/thread.hpp"

namespace duckdb {
struct DropInfo;
class PostgresResult;
class PostgresSchemaEntry;
class PostgresTransaction;

class PostgresCatalogSet {
public:
	PostgresCatalogSet(Catalog &catalog, bool is_loaded);

	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, PostgresTransaction &transaction, const string &name);
	void DropEntry(PostgresTransaction &transaction, DropInfo &info);
	void Scan(ClientContext &context, PostgresTransaction &transaction,
	          const std::function<void(CatalogEntry &)> &callback);
	virtual optional_ptr<CatalogEntry> CreateEntry(PostgresTransaction &transaction, shared_ptr<CatalogEntry> entry);
	void ClearEntries();
	void MarkUnloaded();
	virtual bool SupportReload() const {
		return false;
	}
	virtual optional_ptr<CatalogEntry> ReloadEntry(PostgresTransaction &transaction, const string &name);

protected:
	virtual void LoadEntries(ClientContext &context, PostgresTransaction &transaction) = 0;
	//! Empty (default) means staleness is never checked once loaded
	virtual string GetStalenessQuery(ClientContext &context) const {
		return string();
	}
	void TryLoadEntries(ClientContext &context, PostgresTransaction &transaction);
	void RefreshStalenessSignature(PostgresTransaction &transaction, bool use_transaction_connection);

private:
	//! Runs LoadEntries + RefreshStalenessSignature, must be called with load_lock held
	void LoadEntriesLocked(ClientContext &context, PostgresTransaction &transaction);
	//! Must be called with load_lock held
	void ClearEntriesLocked();
	//! Returns with entry_lock held
	unique_lock<mutex> LoadEntriesForRead(ClientContext &context, PostgresTransaction &transaction);

protected:
public:
	void PromoteStalenessSignature(string signature);

protected:
	Catalog &catalog;

private:
	mutex entry_lock;
	mutex load_lock;
	unordered_map<string, shared_ptr<CatalogEntry>> entries;
	case_insensitive_map_t<string> entry_map;
	atomic<bool> is_loaded;
	atomic<thread_id> loading_thread;
	string staleness_signature;
};

class PostgresInSchemaSet : public PostgresCatalogSet {
public:
	PostgresInSchemaSet(PostgresSchemaEntry &schema, bool is_loaded);

	optional_ptr<CatalogEntry> CreateEntry(PostgresTransaction &transaction, shared_ptr<CatalogEntry> entry) override;

protected:
	PostgresSchemaEntry &schema;
};

struct PostgresResultSlice {
	PostgresResultSlice(shared_ptr<PostgresResult> result_p, idx_t start, idx_t end)
	    : result(std::move(result_p)), start(start), end(end) {
	}

	PostgresResult &GetResult() {
		return *result;
	}

	shared_ptr<PostgresResult> result;
	idx_t start;
	idx_t end;
};

} // namespace duckdb
