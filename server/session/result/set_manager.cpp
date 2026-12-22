#include "server/session/result/set_manager.hpp"

#include "server/session/client_context.hpp"
#include "server/database/database.hpp"

namespace duckdb {

ManagedResultSet::ManagedResultSet() : valid(false) {
}

ManagedResultSet::ManagedResultSet(const std::weak_ptr<DatabaseInstance> &db_p, std::vector<std::shared_ptr<BlockHandle>> &handles_p)
    : valid(true), db(db_p), handles(handles_p) {
}

bool ManagedResultSet::IsValid() const {
	return valid;
}

std::shared_ptr<DatabaseInstance> ManagedResultSet::GetDatabase() const {
	D_ASSERT(IsValid());
	return db.lock();
}

std::vector<std::shared_ptr<BlockHandle>> &ManagedResultSet::GetHandles() {
	D_ASSERT(IsValid());
	return *handles;
}

ResultSetManager::ResultSetManager(DatabaseInstance &db_p) : db(db_p.shared_from_this()) {
}

ResultSetManager &ResultSetManager::Get(ClientContext &context) {
	return Get(*context.db);
}

ResultSetManager &ResultSetManager::Get(DatabaseInstance &db_p) {
	return db_p.GetResultSetManager();
}

ManagedResultSet ResultSetManager::Add(ColumnDataAllocator &allocator) {
	absl::MutexLock guard(lock);
	auto &handles = *open_results.emplace(allocator, std::make_unique<std::vector<std::shared_ptr<BlockHandle>>>()).first->second;
	return ManagedResultSet(db, handles);
}

void ResultSetManager::Remove(ColumnDataAllocator &allocator) {
	absl::MutexLock guard(lock);
	open_results.erase(allocator);
}

} // namespace duckdb
