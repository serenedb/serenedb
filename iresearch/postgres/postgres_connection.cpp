#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/storage/table_storage_info.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/column_list.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/postgres/postgres_connection.hpp"
#include "iresearch/postgres/postgres_logging.hpp"
#include "iresearch/common/types/uuid.hpp"
#include <memory>
#include "iresearch/common/helper.hpp"
#include "iresearch/parallel/task_scheduler.hpp"

namespace duckdb {

OwnedPostgresConnection::OwnedPostgresConnection(PGconn *conn) : connection(conn) {
}

OwnedPostgresConnection::~OwnedPostgresConnection() {
	if (!connection) {
		return;
	}
	PQfinish(connection);
	connection = nullptr;
}

PostgresConnection::PostgresConnection(std::shared_ptr<OwnedPostgresConnection> connection_p)
    : connection(std::move(connection_p)) {
}

PostgresConnection::~PostgresConnection() {
	Close();
}

PostgresConnection::PostgresConnection(PostgresConnection &&other) noexcept {
	std::swap(connection, other.connection);
	std::swap(dsn, other.dsn);
}

PostgresConnection &PostgresConnection::operator=(PostgresConnection &&other) noexcept {
	std::swap(connection, other.connection);
	std::swap(dsn, other.dsn);
	return *this;
}

PostgresConnection PostgresConnection::Open(const std::string &dsn, const std::string &attach_path) {
	PostgresConnection result;
	result.connection = std::make_shared<OwnedPostgresConnection>(PostgresUtils::PGConnect(dsn, attach_path));
	result.dsn = dsn;
	return result;
}

static bool ResultHasError(PGresult *result) {
	if (!result) {
		return true;
	}
	switch (PQresultStatus(result)) {
	case PGRES_COMMAND_OK:
	case PGRES_TUPLES_OK:
		return false;
	default:
		return true;
	}
}

void PostgresConnection::LogQuery(optional_ptr<ClientContext> context, const std::string &query,
                                  std::chrono::steady_clock::time_point start) {
	if (!context) {
		return;
	}
	auto duration =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
	DUCKDB_LOG(*context, PostgresQueryLogType, query, duration);
}

PGresult *PostgresConnection::PQExecute(optional_ptr<ClientContext> context, const std::string &query,
                                        const PostgresParameters &params, int result_format) {
	TaskScheduler::BlockingScope blocking;
	auto start = std::chrono::steady_clock::now();
	PGconn *conn = GetConn();
	PGresult *res = nullptr;

	if (params.Empty()) {
		res = PQexec(GetConn(), query.c_str());
	} else {
		// Unlike PQexec, PQexecParams allows at most one SQL command in the given string.
		res = PQexecParams(conn, query.c_str(), params.Count(), params.Types(), params.Values(), params.Lengths(),
		                   params.Formats(), result_format);
	}
	LogQuery(context, query, start);
	return res;
}

std::unique_ptr<PostgresResult> PostgresConnection::TryQuery(optional_ptr<ClientContext> context, const std::string &query,
                                                        optional_ptr<std::string> error_message,
                                                        const PostgresParameters &params, int result_format,
                                                        optional_ptr<int> error_code) {
	TaskScheduler::BlockingScope blocking;
	absl::MutexLock guard(connection->connection_lock);
	auto result = PQExecute(context, query.c_str(), params, result_format);

	if (ResultHasError(result)) {
		if (error_message) {
			auto error = result ? PQresultErrorMessage(result) : PQerrorMessage(GetConn());
			*error_message = absl::StrCat("Failed to execute query \"", query, "\": ", error);
		}
		if (error_code) {
			*error_code = PostgresUtils::RemoteSqlState(result);
		}
		PQclear(result);
		return nullptr;
	}
	return std::make_unique<PostgresResult>(result);
}

std::unique_ptr<PostgresResult> PostgresConnection::Query(optional_ptr<ClientContext> context, const std::string &query,
                                                     const PostgresParameters &params, int result_format) {
	std::string error_msg;
	int error_code = 0;
	auto result = TryQuery(context, query, &error_msg, params, result_format, &error_code);
	if (!result) {
		THROW_SQL_ERROR(ERR_CODE(error_code), ERR_MSG(error_msg));
	}
	return result;
}

void PostgresConnection::Execute(optional_ptr<ClientContext> context, const std::string &query,
                                 const PostgresParameters &params) {
	Query(context, query, params);
}

std::vector<std::unique_ptr<PostgresResult>> PostgresConnection::ExecuteQueries(ClientContext &context, const std::string &queries) {
	TaskScheduler::BlockingScope blocking;
	auto start = std::chrono::steady_clock::now();
	auto res = PQsendQuery(GetConn(), queries.c_str());
	if (res == 0) {
		LogQuery(context, queries, start);
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_FAILURE),
		                ERR_MSG("Failed to execute query \"", queries, "\": ", PQerrorMessage(GetConn())));
	}
	std::vector<std::unique_ptr<PostgresResult>> results;
	std::string error_message;
	int error_code = 0;
	while (true) {
		auto res = PQgetResult(GetConn());
		if (!res) {
			break;
		}
		auto result = std::make_unique<PostgresResult>(res);
		if (ResultHasError(res)) {
			if (error_message.empty()) {
				error_message = absl::StrCat("Failed to execute query \"", queries, "\": ", PQresultErrorMessage(res));
				error_code = PostgresUtils::RemoteSqlState(res);
			}
			continue;
		}
		if (PQresultStatus(res) != PGRES_TUPLES_OK) {
			continue;
		}
		results.push_back(std::move(result));
	}
	LogQuery(context, queries, start);
	if (!error_message.empty()) {
		THROW_SQL_ERROR(ERR_CODE(error_code), ERR_MSG(error_message));
	}
	return results;
}

PostgresVersion PostgresConnection::GetPostgresVersion(ClientContext &context) {
	auto result = TryQuery(context, "SELECT version(), (SELECT COUNT(*) FROM pg_settings WHERE name LIKE 'rds%')");
	if (!result) {
		PostgresVersion version;
		version.type_v = PostgresInstanceType::UNKNOWN;
		return version;
	}
	auto pg_version_string = result->GetString(0, 0);
	auto version = PostgresUtils::ExtractPostgresVersion(pg_version_string);
	if (result->GetInt64(0, 1) > 0) {
		version.type_v = PostgresInstanceType::AURORA;
	}
	if (absl::StrContains(pg_version_string, "Redshift")) {
		version.type_v = PostgresInstanceType::REDSHIFT;
	}
	return version;
}

bool PostgresConnection::IsOpen() {
	return connection.get();
}

void PostgresConnection::Close() {
	if (!IsOpen()) {
		return;
	}
	connection = nullptr;
}

bool PostgresConnection::PingServer(const std::string &health_check_query) {
	if (!IsOpen()) {
		return false;
	}
	PGconn *conn = GetConn();
	if (PQstatus(conn) != CONNECTION_OK) {
		return false;
	}
	if (health_check_query.empty()) {
		return true;
	}
	TaskScheduler::BlockingScope blocking;
	PGresult *res = PQexec(conn, health_check_query.c_str());
	PostgresResult res_holder(res);
	return PQresultStatus(res) == PGRES_TUPLES_OK;
}

void PostgresConnection::Reset(const std::string &health_check_query) {
	if (!IsOpen()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot reset a connection that is not open"));
	}
	TaskScheduler::BlockingScope blocking;
	PGconn *conn = GetConn();
	auto tx_status = PQtransactionStatus(conn);
	if (tx_status == PQTRANS_INTRANS || tx_status == PQTRANS_INERROR) {
		PGresult *res = PQexec(conn, "ROLLBACK");
		PostgresResult res_holder(res);
	}
	{
		PGresult *res = PQexec(conn, "DISCARD ALL");
		PostgresResult res_holder(res);
		if (PQresultStatus(res) == PGRES_COMMAND_OK) {
			return;
		}
	}
	PQreset(conn);
	if (!PingServer(health_check_query)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_FAILURE), ERR_MSG("Connection reset failure"));
	}
}

} // namespace duckdb
