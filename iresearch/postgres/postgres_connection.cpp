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
	result.connection = std::make_shared<OwnedPostgresConnection>();
	PostgresUtils::PGConnect(result.connection->connection, dsn, attach_path);
	result.dsn = dsn;
	return result;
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

bool PostgresConnection::Run(optional_ptr<ClientContext> context, const std::string &query,
                             const PostgresParameters &params, int result_format, irs::pg::Result &result) {
	auto start = std::chrono::steady_clock::now();
	auto &conn = GetConn();
	const bool ok = params.Empty() && result_format == 0
	                    ? conn.Execute(query, &result)
	                    : conn.Execute(query, params.Bind(), static_cast<int16_t>(result_format), result);
	LogQuery(context, query, start);
	return ok;
}

std::unique_ptr<PostgresResult> PostgresConnection::TryQuery(optional_ptr<ClientContext> context, const std::string &query,
                                                        optional_ptr<std::string> error_message,
                                                        const PostgresParameters &params, int result_format,
                                                        optional_ptr<int> error_code) {
	TaskScheduler::BlockingScope blocking;
	absl::MutexLock guard(connection->connection_lock);
	auto result = std::make_unique<PostgresResult>();
	if (!Run(context, query, params, result_format, result->result)) {
		if (error_message) {
			*error_message = absl::StrCat("Failed to execute query \"", query, "\": ", GetConn().ErrorText());
		}
		if (error_code) {
			*error_code = GetConn().Error().errcode;
		}
		return nullptr;
	}
	return result;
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
	auto start = std::chrono::steady_clock::now();
	std::vector<irs::pg::Result> collected;
	const bool ok = GetConn().Execute(queries, collected);
	LogQuery(context, queries, start);
	if (!ok) {
		THROW_SQL_ERROR(ERR_CODE(GetConn().Error().errcode),
		                ERR_MSG("Failed to execute query \"", queries, "\": ", GetConn().ErrorText()));
	}
	std::vector<std::unique_ptr<PostgresResult>> results;
	results.reserve(collected.size());
	for (auto &collected_result : collected) {
		auto &result = results.emplace_back(std::make_unique<PostgresResult>());
		result->result = std::move(collected_result);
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
	auto &conn = GetConn();
	if (!conn.IsOpen()) {
		return false;
	}
	if (health_check_query.empty()) {
		return true;
	}
	TaskScheduler::BlockingScope blocking;
	irs::pg::Result result;
	return conn.Execute(health_check_query, &result) && result.HasRows();
}

void PostgresConnection::Reset(const std::string &health_check_query) {
	if (!IsOpen()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Cannot reset a connection that is not open"));
	}
	TaskScheduler::BlockingScope blocking;
	auto &conn = GetConn();
	const auto status = conn.TransactionStatus();
	if (status == 'T' || status == 'E') {
		(void)conn.Execute("ROLLBACK", nullptr);
	}
	irs::pg::Result result;
	if (conn.Execute("DISCARD ALL", &result) && !result.HasRows()) {
		return;
	}
	conn.Reset();
	if (!PingServer(health_check_query)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_CONNECTION_FAILURE), ERR_MSG("Connection reset failure"));
	}
}

} // namespace duckdb
