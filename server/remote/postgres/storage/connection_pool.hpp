//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_connection_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <mutex>
#include "server/session/client_context.hpp"

#include "iresearch/utils/basics.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/utils/memory/optional_ptr.hpp"

#include "server/remote/common/pool.hpp"

#include "server/remote/postgres/connection.hpp"

namespace duckdb {
class PostgresCatalog;
class PostgresConnectionPool;

using PostgresPoolConnection = dbconnector::pool::PooledConnection<PostgresConnection>;

class PostgresConnectionPool : public dbconnector::pool::ConnectionPool<PostgresConnection> {
public:
	PostgresConnectionPool(PostgresCatalog &postgres_catalog, ClientContext &context);

public:
	bool TryGetConnection(PostgresPoolConnection &connection);

protected:
	std::unique_ptr<PostgresConnection> CreateNewConnection() override;
	bool CheckConnectionHealthy(PostgresConnection &conn) override;
	void ResetConnection(PostgresConnection &conn) override;

private:
	PostgresCatalog &postgres_catalog;

	bool PoolEnabled();
	static dbconnector::pool::ConnectionPoolConfig CreateConfig(ClientContext &ctx);
};

class PostgresConfigurePoolFunction : public TableFunction {
public:
	PostgresConfigurePoolFunction();
};

} // namespace duckdb
