#include "server/remote/postgres/storage/transaction.hpp"

#include <absl/strings/str_cat.h>

#include "server/session/client_context.hpp"
#include "server/catalog/catalog.hpp"
#include "server/remote/postgres/storage/catalog.hpp"
#include "server/remote/postgres/storage/catalog_set.hpp"
#include "server/parser/parsed_data/create_view_info.hpp"
#include "server/catalog/entry/index.hpp"
#include "server/catalog/entry/view.hpp"
#include "server/remote/postgres/oauth.hpp"
#include "server/remote/postgres/result.hpp"

namespace duckdb {

PostgresTransaction::PostgresTransaction(PostgresCatalog &postgres_catalog, TransactionManager &manager,
                                         ClientContext &context)
    : Transaction(manager, context), access_mode(postgres_catalog.access_mode),
      isolation_level(postgres_catalog.isolation_level) {
	auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context);
	connection = postgres_catalog.GetConnectionPool().Acquire();
}

PostgresTransaction::~PostgresTransaction() = default;

optional_ptr<ClientContext> PostgresTransaction::GetContext() {
	return context.lock();
}

void PostgresTransaction::Start() {
	transaction_state = PostgresTransactionState::TRANSACTION_NOT_YET_STARTED;
}
void PostgresTransaction::Commit() {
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
	std::vector<std::pair<std::reference_wrapper<PostgresCatalogSet>, std::string>> to_promote;
	{
		absl::MutexLock l(pending_signatures_lock);
		to_promote = std::move(pending_signatures);
	}
	for (auto &entry : to_promote) {
		entry.first.get().PromoteStalenessSignature(std::move(entry.second));
	}
}
void PostgresTransaction::Rollback() {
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
	absl::MutexLock l(pending_signatures_lock);
	pending_signatures.clear();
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
	return connection.GetConnection();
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

PostgresConnection &PostgresTransaction::GetConnectionRaw() {
	return connection.GetConnection();
}

std::string PostgresTransaction::GetDSN() {
	return GetConnectionRaw().GetDSN();
}

const std::string &PostgresTransaction::GetExportedSnapshot() {
	if (exported_snapshot.empty()) {
		exported_snapshot = Query("SELECT pg_export_snapshot()")->GetString(0, 0);
	}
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

void PostgresTransaction::StageStalenessSignature(PostgresCatalogSet &catalog_set, std::string signature) {
	absl::MutexLock l(pending_signatures_lock);
	pending_signatures.emplace_back(catalog_set, std::move(signature));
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
