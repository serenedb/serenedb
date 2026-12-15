//===----------------------------------------------------------------------===//
//                         DuckDB
//
// clickhouse_connection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"

#include <clickhouse/client.h>

#include <cstdint>
#include <memory>
#include <string>

namespace duckdb {

struct ClickHouseConnectionParams {
	std::string host;
	uint16_t port = 9000;
	std::string user = "default";
	std::string password;
	std::string database = "default";
	bool secure = false;
	clickhouse::CompressionMethod compression = clickhouse::CompressionMethod::LZ4;

	static ClickHouseConnectionParams FromConnectionString(std::string_view connection_string);
	clickhouse::ClientOptions ToClientOptions() const;
};

//! Parse a decimal port string strictly (no locale, no partial parse),
//! throwing InvalidInputException on failure. Replaces std::stoul.
uint16_t ParseClickHousePort(std::string_view value);

class ClickHouseConnection {
public:
	ClickHouseConnection() = default;
	~ClickHouseConnection() = default;
	// disable copy constructors
	ClickHouseConnection(const ClickHouseConnection &other) = delete;
	ClickHouseConnection &operator=(const ClickHouseConnection &) = delete;
	//! enable move constructors
	ClickHouseConnection(ClickHouseConnection &&other) noexcept = default;
	ClickHouseConnection &operator=(ClickHouseConnection &&) noexcept = default;

public:
	static ClickHouseConnection Open(const ClickHouseConnectionParams &params);

	clickhouse::Client &GetClient();

	//! Wrap `sql` in a clickhouse::Query carrying the session's per-query settings:
	//! ch_statement_timeout_millis -> SETTINGS max_execution_time (ClickHouse's
	//! bound is in fractional seconds). The postgres analog is the SET
	//! statement_timeout applied to scan connections. Used on the scan and execute
	//! paths (not catalog-metadata queries, matching postgres).
	static clickhouse::Query MakeQuery(duckdb::ClientContext &context, const std::string &sql);

	void Execute(optional_ptr<ClientContext> context, clickhouse::Query query);
	void Select(optional_ptr<ClientContext> context, const std::string &sql, clickhouse::SelectCallback callback);
	void BeginSelect(optional_ptr<ClientContext> context, clickhouse::Query query);
	void BeginSelectWithExternalData(optional_ptr<ClientContext> context, clickhouse::Query query,
	                                 const clickhouse::ExternalTables &external_tables);
	void Insert(optional_ptr<ClientContext> context, const std::string &table, const clickhouse::Block &block);
	std::optional<clickhouse::Block> NextBlock();
	void Ping();

	//! Uniform error translation: throw an IOException naming the failed operation and
	//! carrying the SQL that failed.
	[[noreturn]] static void ThrowError(const char *op, const std::string &sql, const std::exception &error);

	//! Whether idle connections are cached for reuse across transactions/scans
	//! (ch_connection_cache; on by default). When off, every lease opens a fresh
	//! connection and returns drop immediately.
	static void SetConnectionCache(bool enabled);
	static bool ConnectionCacheEnabled();

	bool IsOpen() const {
		return client != nullptr;
	}

private:
	explicit ClickHouseConnection(std::unique_ptr<clickhouse::Client> client_p);

	std::unique_ptr<clickhouse::Client> client;
};

} // namespace duckdb
