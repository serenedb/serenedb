//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/database.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/valid_checker.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/object_cache.hpp"

namespace duckdb {
class LocalDatabaseFileSystem;

class BufferManager;
class ConnectionManager;
class FileSystem;
class TaskScheduler;
class GlobalObjectCache;
class ObjectCache;
class SharedObjectCache;
class DatabaseFileSystem;
class LogManager;
class MetricsManager;
class ExternalFileCache;
class MemoryFileSystem;
class ResultSetManager;

class DatabaseInstance : public std::enable_shared_from_this<DatabaseInstance> {
	friend class DuckDB;
	friend class GlobalObjectCache;

public:
	DUCKDB_API DatabaseInstance();
	DUCKDB_API ~DatabaseInstance();

	DUCKDB_API void Stop();

	DBConfig config;

public:
	BufferPool &GetBufferPool() const;
	DUCKDB_API BufferManager &GetBufferManager();
	DUCKDB_API FileSystem &GetFileSystem();
	//! The filesystem of the files the database keeps itself, which enable_external_access does not restrict
	DUCKDB_API FileSystem &GetInternalFileSystem();
	DUCKDB_API FileSystem &GetLocalFileSystem();
	DUCKDB_API ExternalFileCache &GetExternalFileCache();
	DUCKDB_API ResultSetManager &GetResultSetManager();
	DUCKDB_API TaskScheduler &GetScheduler();
	DUCKDB_API SharedObjectCache &GetSharedObjectCache();
	DUCKDB_API ConnectionManager &GetConnectionManager();
	DUCKDB_API ValidChecker &GetValidChecker();
	DUCKDB_API LogManager &GetLogManager() const;
	DUCKDB_API MetricsManager &GetMetricsManager();

	DUCKDB_API static DatabaseInstance &GetDatabase(ClientContext &context);

	DUCKDB_API SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result) const;

private:
	void Initialize(DBConfig *config);
	void RegisterBuiltins();

	void Configure(DBConfig &config, const char *path);

private:
	std::shared_ptr<BufferManager> buffer_manager;
	std::unique_ptr<TaskScheduler> scheduler;
	GlobalObjectCache::Scope object_cache;
	std::unique_ptr<SharedObjectCache> shared_object_cache;
	std::unique_ptr<ConnectionManager> connection_manager;
	ValidChecker db_validity;
	std::unique_ptr<DatabaseFileSystem> db_file_system;
	std::unique_ptr<DatabaseFileSystem> internal_file_system;
	std::unique_ptr<LocalDatabaseFileSystem> local_db_file_system;
	std::unique_ptr<LogManager> log_manager;
	std::unique_ptr<MetricsManager> metrics_manager;
	std::unique_ptr<ExternalFileCache> external_file_cache;
	//! The memory:// filesystem registered with the default virtual filesystem, whose files live in the
	//! external file cache
	optional_ptr<MemoryFileSystem> memory_file_system;
	std::unique_ptr<ResultSetManager> result_set_manager;
};

class DuckDB {
public:
	DUCKDB_API explicit DuckDB(DBConfig *config = nullptr);
	DUCKDB_API explicit DuckDB(DatabaseInstance &instance);

	DUCKDB_API ~DuckDB();

	//! Reference to the actual database instance
	std::shared_ptr<DatabaseInstance> instance;

public:
	DUCKDB_API static const char *SourceID();
	DUCKDB_API static const char *LibraryVersion();
	DUCKDB_API static idx_t StandardVectorSize();
	DUCKDB_API static std::string Platform();
};

} // namespace duckdb
