#include "iresearch/postgres/storage/postgres_transaction.hpp"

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
		GetConnectionRaw().Execute(GetContext(), "COMMIT");
	}
	vector<pair<reference<PostgresCatalogSet>, string>> to_promote;
	{
		lock_guard<mutex> l(pending_signatures_lock);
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
			if (PQstatus(con.GetConn()) == CONNECTION_OK) {
				throw;
			}
		}
	}
	lock_guard<mutex> l(pending_signatures_lock);
	pending_signatures.clear();
}

string PostgresTransaction::GetBeginTransactionQuery() {
	return GetBeginTransactionQuery(isolation_level, access_mode);
}

string PostgresTransaction::GetBeginTransactionQuery(PostgresIsolationLevel isolation_level, AccessMode access_mode) {
	const auto level = [&]() -> std::string_view {
		switch (isolation_level) {
		case PostgresIsolationLevel::READ_COMMITTED:
			return "READ COMMITTED";
		case PostgresIsolationLevel::REPEATABLE_READ:
			return "REPEATABLE READ";
		case PostgresIsolationLevel::SERIALIZABLE:
			return "SERIALIZABLE";
		default:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Unsupported isolation level"));
		}
	}();
	return absl::StrCat("BEGIN TRANSACTION ISOLATION LEVEL ", level,
	                    access_mode == AccessMode::READ_ONLY ? " READ ONLY" : "");
}

PostgresConnection &PostgresTransaction::GetConnectionWithoutTransaction() {
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
		                ERR_MSG("Execution without a Transaction is not possible if a Transaction already started"));
	}
	if (access_mode == AccessMode::READ_ONLY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
		                ERR_MSG("Execution without a Transaction is not possible in Read Only Mode"));
	}
	return connection.GetConnection();
}

PostgresConnection &PostgresTransaction::GetConnection() {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		string query = GetBeginTransactionQuery();
		con.Execute(GetContext(), query);
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
	}
	return con;
}

PostgresConnection &PostgresTransaction::GetConnectionRaw() {
	return connection.GetConnection();
}

string PostgresTransaction::GetDSN() {
	return GetConnectionRaw().GetDSN();
}

const string &PostgresTransaction::GetExportedSnapshot() {
	if (exported_snapshot.empty()) {
		exported_snapshot = Query("SELECT pg_export_snapshot()")->GetString(0, 0);
	}
	return exported_snapshot;
}

unique_ptr<PostgresResult> PostgresTransaction::Query(const string &query, const PostgresParameters &params) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		if (params.Empty()) {
			return con.Query(GetContext(), absl::StrCat(GetBeginTransactionQuery(), ";\n", query));
		}
		// PQexecParams allows a single command only -- start the transaction
		// separately.
		con.Execute(GetContext(), GetBeginTransactionQuery());
		return con.Query(GetContext(), query, params);
	}
	return con.Query(GetContext(), query, params);
}

unique_ptr<PostgresResult> PostgresTransaction::QueryWithoutTransaction(const string &query,
                                                                        const PostgresParameters &params) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_ACTIVE_SQL_TRANSACTION),
		                ERR_MSG("Execution without a Transaction is not possible if a Transaction already started"));
	}
	if (access_mode == AccessMode::READ_ONLY) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_READ_ONLY_SQL_TRANSACTION),
		                ERR_MSG("Execution without a Transaction is not possible in Read Only Mode"));
	}
	return con.Query(GetContext(), query, params);
}

vector<unique_ptr<PostgresResult>> PostgresTransaction::ExecuteQueries(ClientContext &context, const string &queries) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		return con.ExecuteQueries(context, absl::StrCat(GetBeginTransactionQuery(), ";\n", queries));
	}
	return con.ExecuteQueries(context, queries);
}

optional_ptr<CatalogEntry> PostgresTransaction::ReferenceEntry(shared_ptr<CatalogEntry> &entry) {
	auto &ref = *entry;
	lock_guard<mutex> l(referenced_entries_lock);
	referenced_entries.emplace(ref, entry);
	return ref;
}

void PostgresTransaction::StageStalenessSignature(PostgresCatalogSet &catalog_set, string signature) {
	lock_guard<mutex> l(pending_signatures_lock);
	pending_signatures.emplace_back(catalog_set, std::move(signature));
}

string PostgresTransaction::GetTemporarySchema() {
	if (temporary_schema.empty()) {
		auto result = Query("SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
		if (result->Count() < 1) {
			// no temporary tables exist yet in this connection
			// create a random temporary table and return
			Query("CREATE TEMPORARY TABLE __internal_temporary_table(i INTEGER)");
			result = Query("SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
			if (result->Count() < 1) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Could not find temporary schema pg_temp_NNN for this connection"));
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
