#include "iresearch/postgres/storage/postgres_transaction.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include "iresearch/main/client_context.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_catalog_set.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/catalog/catalog_entry/index_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/postgres/postgres_oauth.hpp"
#include "iresearch/postgres/postgres_result.hpp"

namespace duckdb {

PostgresTransaction::PostgresTransaction(PostgresCatalog &postgres_catalog, TransactionManager &manager,
                                         ClientContext &context)
    : Transaction(manager, context), postgres_catalog(postgres_catalog), access_mode(postgres_catalog.access_mode),
      isolation_level(postgres_catalog.isolation_level) {
}

PostgresTransaction::~PostgresTransaction() = default;

optional_ptr<ClientContext> PostgresTransaction::GetContext() {
	return context.lock();
}

void PostgresTransaction::Start() {
	transaction_state = PostgresTransactionState::TRANSACTION_NOT_YET_STARTED;
}
void PostgresTransaction::Commit() {
	absl::Cleanup discard = [this] noexcept {
		DiscardCatalogChanges();
	};
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_FINISHED;
		auto &con = GetConnectionRaw();
		try {
			con.Execute(GetContext(), "COMMIT");
		} catch (const std::exception &) {
			if (!IsReadOnly() || con.GetConn().IsOpen()) {
				throw;
			}
		}
	}
	std::move(discard).Cancel();
	for (auto &change : TakeCatalogChanges()) {
		if (change.signature) {
			change.set.PromoteStalenessSignature(std::move(*change.signature));
		}
	}
}
void PostgresTransaction::Rollback() {
	absl::Cleanup discard = [this] noexcept {
		DiscardCatalogChanges();
	};
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_FINISHED;
		auto &con = GetConnectionRaw();
		try {
			con.Execute(GetContext(), "ROLLBACK");
		} catch (const std::exception &) {
			if (con.GetConn().IsOpen()) {
				throw;
			}
		}
	}
}

std::string PostgresTransaction::GetBeginTransactionQuery() {
	return GetBeginTransactionQuery(isolation_level, access_mode);
}

std::string PostgresTransaction::GetBeginTransactionQuery(PostgresIsolationLevel isolation_level, AccessMode access_mode) {
	const auto level = [&]() -> std::string_view {
		switch (isolation_level) {
		case PostgresIsolationLevel::READ_COMMITTED:
			return "READ COMMITTED";
		case PostgresIsolationLevel::REPEATABLE_READ:
			return "REPEATABLE READ";
		case PostgresIsolationLevel::SERIALIZABLE:
			return "SERIALIZABLE";
		default:
			throw InternalException("Unsupported isolation level");
		}
	}();
	return absl::StrCat("BEGIN TRANSACTION ISOLATION LEVEL ", level,
	                    access_mode == AccessMode::READ_ONLY ? " READ ONLY" : "");
}

PostgresConnection &PostgresTransaction::GetConnectionWithoutTransaction() {
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		throw std::runtime_error("Execution without a Transaction is not possible if a Transaction already started");
	}
	if (access_mode == AccessMode::READ_ONLY) {
		throw std::runtime_error("Execution without a Transaction is not possible in Read Only Mode");
	}
	return GetConnectionRaw();
}

PostgresConnection &PostgresTransaction::GetConnection() {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		std::string query = GetBeginTransactionQuery();
		con.Execute(GetContext(), query);
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
	}
	return con;
}

void PostgresTransaction::AcquireConnection() {
	acquired.Call([&] {
		auto &client = *GetContext();
		client.InterruptCheck();
		auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(client);
		connection = postgres_catalog.GetConnectionPool().Acquire();
	});
}

PostgresConnection &PostgresTransaction::GetConnectionRaw() {
	AcquireConnection();
	return connection.GetConnection();
}

PostgresPoolConnection PostgresTransaction::TakeConnection() {
	auto &pool = postgres_catalog.GetConnectionPool();
	if (pool.GetAcquireMode() != dbconnector::pool::AcquireMode::FORCE) {
		GetConnectionRaw();
	}
	auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(*GetContext());
	return pool.ForceAcquire();
}

const std::string &PostgresTransaction::GetExportedSnapshot() {
	exported.Call([&] { exported_snapshot = Query("SELECT pg_export_snapshot()")->GetString(0, 0); });
	return exported_snapshot;
}

std::unique_ptr<PostgresResult> PostgresTransaction::Query(const std::string &query, const PostgresParameters &params) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		if (params.Empty()) {
			return con.Query(GetContext(), absl::StrCat(GetBeginTransactionQuery(), ";\n", query));
		}
		con.Execute(GetContext(), GetBeginTransactionQuery());
		return con.Query(GetContext(), query, params);
	}
	return con.Query(GetContext(), query, params);
}

std::unique_ptr<PostgresResult> PostgresTransaction::QueryWithoutTransaction(const std::string &query,
                                                                        const PostgresParameters &params) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		throw std::runtime_error("Execution without a Transaction is not possible if a Transaction already started");
	}
	if (access_mode == AccessMode::READ_ONLY) {
		throw std::runtime_error("Execution without a Transaction is not possible in Read Only Mode");
	}
	return con.Query(GetContext(), query, params);
}

std::vector<std::unique_ptr<PostgresResult>> PostgresTransaction::ExecuteQueries(ClientContext &context, const std::string &queries) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		return con.ExecuteQueries(context, absl::StrCat(GetBeginTransactionQuery(), ";\n", queries));
	}
	return con.ExecuteQueries(context, queries);
}

optional_ptr<CatalogEntry> PostgresTransaction::ReferenceEntry(std::shared_ptr<CatalogEntry> &entry) {
	auto &ref = *entry;
	absl::MutexLock l(referenced_entries_lock);
	referenced_entries.emplace(ref, entry);
	return ref;
}

void PostgresTransaction::StageCatalogChange(PostgresCatalogSet &catalog_set, std::optional<std::string> signature) {
	const absl::MutexLock lock(changes_lock);
	pending_changes.emplace_back(catalog_set, std::move(signature));
}

std::vector<PostgresTransaction::CatalogChange> PostgresTransaction::TakeCatalogChanges() {
	const absl::MutexLock lock(changes_lock);
	return std::move(pending_changes);
}

void PostgresTransaction::DiscardCatalogChanges() {
	for (auto &change : TakeCatalogChanges()) {
		if (!change.signature) {
			change.set.ClearEntries();
		}
	}
}

std::string PostgresTransaction::GetTemporarySchema() {
	if (temporary_schema.empty()) {
		auto result = Query("SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
		if (result->Count() < 1) {
			// no temporary tables exist yet in this connection
			// create a random temporary table and return
			Query("CREATE TEMPORARY TABLE __internal_temporary_table(i INTEGER)");
			result = Query("SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
			if (result->Count() < 1) {
				throw BinderException("Could not find temporary schema pg_temp_NNN for this connection");
			}
		}
		temporary_schema = result->GetString(0, 0);
	}
	return temporary_schema;
}

PostgresTransaction &PostgresTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<PostgresTransaction>();
}

} // namespace duckdb
