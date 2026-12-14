#include "iresearch/main/connection_manager.hpp"
#include "iresearch/common/exception/transaction_exception.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/planner/extension_callback.hpp"

namespace duckdb {

ConnectionManager::ConnectionManager() : connection_count(0), current_connection_id(0) {
}

void ConnectionManager::AddConnection(ClientContext &context) {
	absl::MutexLock lock(connections_lock);
	for (auto &callback : ExtensionCallback::Iterate(context)) {
		callback->OnConnectionOpened(context);
	}
	connections[context] = std::weak_ptr<ClientContext>(context.shared_from_this());
	connection_count = connections.size();
}

void ConnectionManager::RemoveConnection(ClientContext &context) {
	absl::MutexLock lock(connections_lock);
	for (auto &callback : ExtensionCallback::Iterate(context)) {
		callback->OnConnectionClosed(context);
	}
	connections.erase(context);
	connection_count = connections.size();
}

idx_t ConnectionManager::GetConnectionCount() const {
	return connection_count;
}

void ConnectionManager::AssignConnectionId(Connection &connection) {
	connection.context->connection_id = current_connection_id.fetch_add(1, std::memory_order_relaxed) + 1;
}

std::vector<std::shared_ptr<ClientContext>> ConnectionManager::GetConnectionList() {
	absl::MutexLock lock(connections_lock);
	std::vector<std::shared_ptr<ClientContext>> result;
	erase_if(connections, [&](auto &entry) {
		auto connection = entry.second.lock();
		if (!connection) {
			return true;
		}
		result.push_back(std::move(connection));
		return false;
	});
	connection_count = connections.size();
	return result;
}

} // namespace duckdb
