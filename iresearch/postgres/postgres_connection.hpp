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
class PostgresBinaryWriter;
class PostgresTextWriter;
struct PostgresBinaryReader;
class PostgresSchemaEntry;
class PostgresTableEntry;
class PostgresStatement;
class PostgresResult;
struct IndexInfo;

struct OwnedPostgresConnection {
	explicit OwnedPostgresConnection(PGconn *conn = nullptr);
	OwnedPostgresConnection(const OwnedPostgresConnection &) = delete;
	OwnedPostgresConnection &operator=(const OwnedPostgresConnection &) = delete;
	~OwnedPostgresConnection();

	PGconn *connection;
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
	std::unique_ptr<PostgresResult> TryQuery(optional_ptr<ClientContext> context, const std::string &query,
	                                    optional_ptr<std::string> error_message = nullptr,
	                                    const PostgresParameters &params = PostgresParameters(), int result_format = 0,
	                                    optional_ptr<int> error_code = nullptr);
	std::unique_ptr<PostgresResult> Query(optional_ptr<ClientContext> context, const std::string &query,
	                                 const PostgresParameters &params = PostgresParameters(), int result_format = 0);

	//! Submits a set of queries to be executed in the connection.
	std::vector<std::unique_ptr<PostgresResult>> ExecuteQueries(ClientContext &context, const std::string &queries);

	PostgresVersion GetPostgresVersion(ClientContext &context);

	void BeginCopyTo(ClientContext &context, PostgresCopyState &state, PostgresCopyFormat format,
	                 const std::string &schema_name, const std::string &table_name, const std::vector<std::string> &column_names);
	void CopyData(data_ptr_t buffer, idx_t size);
	void CopyData(PostgresBinaryWriter &writer);
	void CopyData(PostgresTextWriter &writer);
	void CopyChunk(ClientContext &context, PostgresCopyState &state, DataChunk &chunk, DataChunk &varchar_chunk);
	void FinishCopyTo(PostgresCopyState &state);

	void BeginCopyFrom(ClientContext &context, const std::string &query, ExecStatusType expected_result);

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

	PGconn *GetConn() {
		if (!connection || !connection->connection) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("PostgresConnection::GetConn - no connection available"));
		}
		return connection->connection;
	}

	static void LogQuery(optional_ptr<ClientContext> context, const std::string &query,
	                     std::chrono::steady_clock::time_point start);

private:
	PGresult *PQExecute(optional_ptr<ClientContext> context, const std::string &query,
	                    const PostgresParameters &params = PostgresParameters(), int result_format = 0);

	std::shared_ptr<OwnedPostgresConnection> connection;
	std::string dsn;
};

} // namespace duckdb
