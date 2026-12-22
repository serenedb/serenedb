//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_connection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/postgres/postgres_parameters.hpp"
#include "iresearch/postgres/postgres_result.hpp"
#include <memory>

#include <chrono>

namespace duckdb {
struct PostgresBinaryReader;
class PostgresSchemaEntry;
class PostgresTableEntry;
class PostgresStatement;
class PostgresResult;
struct IndexInfo;

struct OwnedPostgresConnection {
	irs::pg::Connection connection;
	absl::Mutex connection_lock;
};

class PostgresConnection {
public:
	explicit PostgresConnection(std::shared_ptr<OwnedPostgresConnection> connection = nullptr);
	~PostgresConnection();
	// disable copy constructors
	PostgresConnection(const PostgresConnection &other) = delete;
	PostgresConnection &operator=(const PostgresConnection &) = delete;
	//! enable move constructors
	PostgresConnection(PostgresConnection &&other) noexcept;
	PostgresConnection &operator=(PostgresConnection &&) noexcept;

public:
	static PostgresConnection Open(const std::string &dsn, const std::string &attach_path);
	void Execute(optional_ptr<ClientContext> context, const std::string &query,
	             const PostgresParameters &params = PostgresParameters());
	void Execute(ClientContext &context, const std::string &query, const std::string &select, irs::pg::Result &described);
	std::unique_ptr<PostgresResult> TryQuery(optional_ptr<ClientContext> context, const std::string &query,
	                                    optional_ptr<std::string> error_message = nullptr,
	                                    const PostgresParameters &params = PostgresParameters(), int result_format = 0,
	                                    optional_ptr<irs::pg::Result> described = nullptr);
	std::unique_ptr<PostgresResult> Query(optional_ptr<ClientContext> context, const std::string &query,
	                                 const PostgresParameters &params = PostgresParameters(), int result_format = 0,
	                                 optional_ptr<irs::pg::Result> described = nullptr);

	//! Submits a set of queries to be executed in the connection.
	std::vector<std::unique_ptr<PostgresResult>> ExecuteQueries(ClientContext &context, const std::string &queries);

	PostgresVersion GetPostgresVersion(ClientContext &context);

	void BeginCopyTo(ClientContext &context, PostgresCopyState &state, PostgresCopyFormat format,
	                 const std::string &schema_name, const std::string &table_name, const std::vector<std::string> &column_names);
	void CopyChunk(ClientContext &context, PostgresCopyState &state, DataChunk &chunk);
	void FinishCopyTo(PostgresCopyState &state);

	bool IsOpen();
	void Close();
	bool PingServer(const std::string &health_check_query);
	void Reset(const std::string &health_check_query);

	std::shared_ptr<OwnedPostgresConnection> GetConnection() {
		return connection;
	}
	std::string GetDSN() {
		return dsn;
	}

	irs::pg::Connection &GetConn() {
		if (!connection) {
			throw InternalException("PostgresConnection::GetConn - no connection available");
		}
		return connection->connection;
	}

	static void LogQuery(optional_ptr<ClientContext> context, const std::string &query,
	                     std::chrono::steady_clock::time_point start);
	[[noreturn]] static void ThrowRefused(ClientContext &context, int code, const std::string &message);

private:
	bool Run(optional_ptr<ClientContext> context, const std::string &query, const PostgresParameters &params,
	         int result_format, irs::pg::Result &result, optional_ptr<irs::pg::Result> described);

	std::shared_ptr<OwnedPostgresConnection> connection;
	std::string dsn;
};

} // namespace duckdb
