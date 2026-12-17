#include "iresearch/postgres/storage/postgres_catalog_set.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"

#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"
#include "iresearch/parser/parsed_data/drop_info.hpp"
#include "iresearch/postgres/storage/postgres_schema_entry.hpp"

#include <absl/cleanup/cleanup.h>
#include <mutex>

namespace duckdb {

PostgresCatalogSet::PostgresCatalogSet(Catalog &catalog, bool is_loaded_p)
    : catalog(catalog), is_loaded(is_loaded_p), loading_thread(std::thread::id()) {
}

optional_ptr<CatalogEntry> PostgresCatalogSet::GetEntry(ClientContext &context, PostgresTransaction &transaction,
                                                        const std::string &name) {
	{
		auto l = LoadEntriesForRead(context, transaction);
		auto entry = entries.find(name);
		if (entry != entries.end()) {
			// entry found
			return transaction.ReferenceEntry(entry->second);
		}
		// check the case insensitive map if there are any entries
		auto name_entry = entry_map.find(name);
		if (name_entry != entry_map.end()) {
			// try again with the entry we found in the case insensitive map
			auto entry = entries.find(name_entry->second);
			if (entry != entries.end()) {
				// still not found
				return transaction.ReferenceEntry(entry->second);
			}
		}
	}
	// entry not found
	if (SupportReload()) {
		if (loading_thread == ThreadUtil::GetThreadId()) {
			return nullptr;
		}
		absl::MutexLock lock(load_lock);
		// try loading entries again - maybe there has been a change remotely
		auto entry = ReloadEntry(transaction, name);
		if (entry) {
			return entry;
		}
	}
	return nullptr;
}

static std::string ComputeStalenessSignature(PostgresResult &result) {
	if (result.ColumnCount() < 3) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("pg_staleness_query must return at least 3 columns (identity, name, revision marker), got ",
		                        result.ColumnCount()));
	}
	constexpr std::string_view field_separator("\0", 1);
	std::string signature;
	auto rows = result.Count();
	for (idx_t row = 0; row < rows; row++) {
		absl::StrAppend(&signature, result.GetStringRef(row, 0).AsView(), field_separator,
		                result.GetStringRef(row, 1).AsView(), field_separator, result.GetStringRef(row, 2).AsView(),
		                "\x01");
	}
	return signature;
}

//! Runs the staleness query on a short-lived pooled connection, not the caller's own.
//! Avoids pinning the caller's connection (and, under PgBouncer transaction-mode pooling,
//! a backend slot) for the round-trip.
static std::unique_ptr<PostgresResult> RunStalenessQuery(Catalog &catalog, ClientContext &context,
                                                    const std::string &staleness_query) {
	auto connection = catalog.Cast<PostgresCatalog>().GetConnectionPool().Acquire();
	return connection.GetConnection().Query(context, staleness_query);
}

void PostgresCatalogSet::RefreshStalenessSignature(PostgresTransaction &transaction, bool use_transaction_connection) {
	auto &context = *transaction.GetContext();
	auto staleness_query = GetStalenessQuery(context);
	if (staleness_query.empty()) {
		return;
	}
	auto result = use_transaction_connection ? transaction.Query(staleness_query)
	                                         : RunStalenessQuery(catalog, context, staleness_query);
	auto signature = ComputeStalenessSignature(*result);
	if (transaction.GetTransactionState() == PostgresTransactionState::TRANSACTION_STARTED) {
		// transaction still open - only valid on commit, since xmin reverts on rollback
		transaction.StageStalenessSignature(*this, std::move(signature));
		return;
	}
	staleness_signature = std::move(signature);
}

void PostgresCatalogSet::PromoteStalenessSignature(std::string signature) {
	// called from Commit(), possibly a different thread than the one that staged it
	absl::MutexLock lock(load_lock);
	staleness_signature = std::move(signature);
}

void PostgresCatalogSet::LoadEntriesLocked(ClientContext &context, PostgresTransaction &transaction) {
	loading_thread = ThreadUtil::GetThreadId();
	absl::Cleanup reset_loader = [this] noexcept {
		loading_thread = std::thread::id();
	};
	absl::Cleanup rollback = [this] noexcept {
		ClearEntriesLocked();
	};
	LoadEntries(context, transaction);
	RefreshStalenessSignature(transaction, /*use_transaction_connection=*/false);
	is_loaded = true;
	std::move(rollback).Cancel();
}

std::unique_lock<absl::Mutex> PostgresCatalogSet::LoadEntriesForRead(ClientContext &context, PostgresTransaction &transaction) {
	while (true) {
		TryLoadEntries(context, transaction);
		std::unique_lock<absl::Mutex> l(entry_lock);
		// the loading thread may read partially loaded entries
		if (is_loaded || loading_thread == ThreadUtil::GetThreadId()) {
			return l;
		}
	}
}

void PostgresCatalogSet::TryLoadEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (loading_thread == ThreadUtil::GetThreadId()) {
		return;
	}
	if (is_loaded) {
		auto staleness_query = GetStalenessQuery(context);
		if (staleness_query.empty()) {
			return;
		}
		// runs outside load_lock - avoids blocking other threads on this thread's network round-trip
		auto result = RunStalenessQuery(catalog, context, staleness_query);
		auto signature = ComputeStalenessSignature(*result);

		absl::MutexLock lock(load_lock);
		if (is_loaded) {
			if (signature == staleness_signature) {
				return;
			}
			ClearEntriesLocked();
		}
		// else: someone else cleared/reloaded while we were checking - fall through to the
		// reload below, still holding load_lock.
		LoadEntriesLocked(context, transaction);
		return;
	}

	absl::MutexLock lock(load_lock);
	if (is_loaded) {
		// someone else already loaded while we were waiting for the lock.
		return;
	}
	LoadEntriesLocked(context, transaction);
}

optional_ptr<CatalogEntry> PostgresCatalogSet::ReloadEntry(PostgresTransaction &transaction, const std::string &name) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("PostgresCatalogSet does not support ReloadEntry"));
}

void PostgresCatalogSet::DropEntry(PostgresTransaction &transaction, DropInfo &info) {
	const auto &qualified_name = info.GetQualifiedName();
	const auto &entry_name = qualified_name.Name().GetIdentifierName();
	const bool qualify = !qualified_name.Schema().empty() && info.type != CatalogType::SCHEMA_ENTRY;
	transaction.Query(absl::StrCat(
	    "DROP ", CatalogTypeToString(info.type), " ",
	    info.if_not_found == OnEntryNotFound::RETURN_NULL ? " IF EXISTS " : "",
	    qualify ? PostgresUtils::WriteIdentifier(qualified_name.Schema().GetIdentifierName()) : std::string(),
	    qualify ? "." : "", PostgresUtils::WriteIdentifier(entry_name), info.cascade ? " CASCADE" : ""));

	// erase the entry from the catalog set
	{
		absl::MutexLock load_guard(load_lock);
		absl::MutexLock entry_guard(entry_lock);
		if (entries.erase(entry_name) != 0) {
			auto name_it = entry_map.find(entry_name);
			if (name_it != entry_map.end() && name_it->second == entry_name) {
				entry_map.erase(name_it);
			}
		}
	}
	RefreshStalenessSignature(transaction, /*use_transaction_connection=*/true);
}

void PostgresCatalogSet::Scan(ClientContext &context, PostgresTransaction &transaction,
                              const std::function<void(CatalogEntry &)> &callback) {
	auto l = LoadEntriesForRead(context, transaction);
	for (auto &entry : entries) {
		transaction.ReferenceEntry(entry.second);
		callback(*entry.second);
	}
}

optional_ptr<CatalogEntry> PostgresCatalogSet::CreateEntry(PostgresTransaction &transaction,
                                                           std::shared_ptr<CatalogEntry> entry) {
	absl::MutexLock l(entry_lock);
	if (entry->name.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("PostgresCatalogSet::CreateEntry called with empty name"));
	}
	auto name = entry->name;
	entry_map.emplace(name, name);
	auto [it, inserted] = entries.emplace(name, std::move(entry));
	return transaction.ReferenceEntry(it->second);
}

void PostgresCatalogSet::ClearEntriesLocked() {
	absl::MutexLock entry_guard(entry_lock);
	entry_map.clear();
	entries.clear();
	is_loaded = false;
}

void PostgresCatalogSet::ClearEntries() {
	absl::MutexLock load_guard(load_lock);
	ClearEntriesLocked();
}

void PostgresCatalogSet::MarkUnloaded() {
	is_loaded = false;
}

PostgresInSchemaSet::PostgresInSchemaSet(PostgresSchemaEntry &schema, bool is_loaded)
    : PostgresCatalogSet(schema.ParentCatalog(), is_loaded), schema(schema) {
}

optional_ptr<CatalogEntry> PostgresInSchemaSet::CreateEntry(PostgresTransaction &transaction,
                                                            std::shared_ptr<CatalogEntry> entry) {
	entry->internal = entry->internal || schema.internal;
	return PostgresCatalogSet::CreateEntry(transaction, std::move(entry));
}

} // namespace duckdb
