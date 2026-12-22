//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/result_set_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>
#include <memory>
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

class DatabaseInstance;
class ClientContext;
class BlockHandle;
class ColumnDataAllocator;

class ManagedResultSet : public std::enable_shared_from_this<ManagedResultSet> {
public:
	ManagedResultSet();
	ManagedResultSet(const std::weak_ptr<DatabaseInstance> &db, std::vector<std::shared_ptr<BlockHandle>> &handles);

public:
	bool IsValid() const;
	std::shared_ptr<DatabaseInstance> GetDatabase() const;
	std::vector<std::shared_ptr<BlockHandle>> &GetHandles();

private:
	bool valid;
	std::weak_ptr<DatabaseInstance> db;
	optional_ptr<std::vector<std::shared_ptr<BlockHandle>>> handles;
};

class ResultSetManager {
public:
	explicit ResultSetManager(DatabaseInstance &db);

public:
	static ResultSetManager &Get(ClientContext &context);
	static ResultSetManager &Get(DatabaseInstance &db);
	ManagedResultSet Add(ColumnDataAllocator &allocator);
	void Remove(ColumnDataAllocator &allocator);

private:
	absl::Mutex lock;
	std::weak_ptr<DatabaseInstance> db;
	reference_map_t<ColumnDataAllocator, std::unique_ptr<std::vector<std::shared_ptr<BlockHandle>>>> open_results;
};

} // namespace duckdb
