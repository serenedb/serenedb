//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/connection_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/main/client_context.hpp"
#include <vector>

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class Connection;

class ConnectionManager {
public:
	ConnectionManager();

	void AddConnection(ClientContext &context);
	void RemoveConnection(ClientContext &context);

	std::vector<std::shared_ptr<ClientContext>> GetConnectionList();
	const reference_map_t<ClientContext, std::weak_ptr<ClientContext>> &GetConnectionListReference() const {
		return connections;
	}
	idx_t GetConnectionCount() const;

	void AssignConnectionId(Connection &connection);

	static ConnectionManager &Get(DatabaseInstance &db);
	static ConnectionManager &Get(ClientContext &context);

private:
	absl::Mutex connections_lock;
	reference_map_t<ClientContext, std::weak_ptr<ClientContext>> connections;
	std::atomic<idx_t> connection_count;
	std::atomic<connection_t> current_connection_id;
};

} // namespace duckdb
