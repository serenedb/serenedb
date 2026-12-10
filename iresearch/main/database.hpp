//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/database.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/common/atomic.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/valid_checker.hpp"

namespace duckdb {
class LocalDatabaseFileSystem;

class BufferManager;
class DatabaseManager;
class ExternalResourceTypeRegistry;
class ExternalResourcesManager;
class StorageManager;
class Catalog;
class TransactionManager;
class ConnectionManager;
class FileSystem;
class TaskScheduler;
class ObjectCache;
class SharedObjectCache;
struct AttachInfo;
struct AttachOptions;
class DatabaseFileSystem;
struct DatabaseCacheEntry;
class LogManager;
class MetricsManager;
class ExternalFileCache;
class MemoryFileSystem;
class ResultSetManager;

class DatabaseInstance : public enable_shared_from_this<DatabaseInstance> {
	friend class DuckDB;

public:
	DUCKDB_API DatabaseInstance();
	DUCKDB_API ~DatabaseInstance();

	DBConfig config;

public:
	BufferPool &GetBufferPool() const;
	DUCKDB_API SecretManager &GetSecretManager();
	DUCKDB_API BufferManager &GetBufferManager();
	DUCKDB_API const BufferManager &GetBufferManager() const;
	DUCKDB_API DatabaseManager &GetDatabaseManager();
	DUCKDB_API ExternalResourceTypeRegistry &GetExternalResourceTypeRegistry();
	DUCKDB_API ExternalResourcesManager &GetExternalResourcesManager();
	DUCKDB_API FileSystem &GetFileSystem();
	//! The filesystem of the files the database keeps itself, which enable_external_access does not restrict
	DUCKDB_API FileSystem &GetInternalFileSystem();
	DUCKDB_API FileSystem &GetLocalFileSystem();
	DUCKDB_API ExternalFileCache &GetExternalFileCache();
	DUCKDB_API ResultSetManager &GetResultSetManager();
	DUCKDB_API TaskScheduler &GetScheduler();
	DUCKDB_API ObjectCache &GetObjectCache();
	DUCKDB_API SharedObjectCache &GetSharedObjectCache();
	DUCKDB_API ConnectionManager &GetConnectionManager();
	DUCKDB_API ValidChecker &GetValidChecker();
	DUCKDB_API LogManager &GetLogManager() const;
	DUCKDB_API MetricsManager &GetMetricsManager();

	idx_t NumberOfThreads();

	DUCKDB_API static DatabaseInstance &GetDatabase(ClientContext &context);
	DUCKDB_API static const DatabaseInstance &GetDatabase(const ClientContext &context);

	DUCKDB_API SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result) const;

	DUCKDB_API shared_ptr<EncryptionUtil> GetEncryptionUtil(bool read_only = false);
	shared_ptr<EncryptionUtil> GetMbedTLSUtil(bool force_mbedtls) const;

	shared_ptr<AttachedDatabase> CreateAttachedDatabase(ClientContext &context, AttachInfo &info,
	                                                    AttachOptions &options);

	DUCKDB_API void PublishSecurity(shared_ptr<const SecuritySnapshot> snapshot, idx_t catalog_version);
	DUCKDB_API bool SecurityCurrent(idx_t catalog_version) const;
	DUCKDB_API shared_ptr<const SecuritySnapshot> GetSecurity() const;
	const SecuritySnapshot *CurrentSecurity() const {
		return current_security.load(std::memory_order_acquire);
	}

private:
	//! Initializes the instance and attaches the main database at `path` (in-memory when null).
	void Initialize(const char *path, DBConfig *config);
	//! Initializes the instance without attaching a database: the system catalog is the only catalog until one is
	//! attached (ATTACH, or DatabaseManager::AttachDatabase).
	void InitializeEmpty(DBConfig *config);
	//! The part of initialization shared by both, up to the main database.
	void InitializeInstance(const char *path, DBConfig *config);
	//! Launches the scheduler threads; last, since storage init races on the catalog otherwise.
	void StartScheduler();
	void CheckUnrecognizedOptions();
	void CreateMainDatabase();
	void RegisterBuiltinExtensions();

	void Configure(DBConfig &config, const char *path);

private:
	shared_ptr<BufferManager> buffer_manager;
	unique_ptr<DatabaseManager> db_manager;
	unique_ptr<ExternalResourceTypeRegistry> external_resource_type_registry;
	unique_ptr<ExternalResourcesManager> external_resources_manager;
	unique_ptr<TaskScheduler> scheduler;
	unique_ptr<ObjectCache> object_cache;
	unique_ptr<SharedObjectCache> shared_object_cache;
	unique_ptr<ConnectionManager> connection_manager;
	ValidChecker db_validity;
	unique_ptr<DatabaseFileSystem> db_file_system;
	unique_ptr<DatabaseFileSystem> internal_file_system;
	unique_ptr<LocalDatabaseFileSystem> local_db_file_system;
	unique_ptr<LogManager> log_manager;
	unique_ptr<MetricsManager> metrics_manager;
	unique_ptr<ExternalFileCache> external_file_cache;
	//! The memory:// filesystem registered with the default virtual filesystem, whose files live in the
	//! external file cache
	optional_ptr<MemoryFileSystem> memory_file_system;
	unique_ptr<ResultSetManager> result_set_manager;
	mutable mutex security_lock;
	shared_ptr<const SecuritySnapshot> security;
	idx_t security_version = 0;
	atomic<const SecuritySnapshot *> current_security {nullptr};
};

//! The database object. This object holds the catalog and all the
//! database-specific meta information.
class DuckDB {
public:
	DUCKDB_API explicit DuckDB(const char *path = nullptr, DBConfig *config = nullptr);
	DUCKDB_API explicit DuckDB(const string &path, DBConfig *config = nullptr);
	DUCKDB_API explicit DuckDB(DatabaseInstance &instance);

	DUCKDB_API ~DuckDB();

	//! Creates an instance with no database attached. Databases are attached to it later (ATTACH, or
	//! DatabaseManager::AttachDatabase); until then only the system catalog and each connection's temporary catalog
	//! exist, and statements that need a default database fail.
	DUCKDB_API static shared_ptr<DuckDB> CreateEmpty(DBConfig *config = nullptr);

	//! Reference to the actual database instance
	shared_ptr<DatabaseInstance> instance;

public:
	DUCKDB_API FileSystem &GetFileSystem();

	DUCKDB_API idx_t NumberOfThreads();
	DUCKDB_API static const char *SourceID();
	DUCKDB_API static const char *LibraryVersion();
	DUCKDB_API static const char *ReleaseCodename();
	DUCKDB_API static idx_t StandardVectorSize();
	DUCKDB_API static string Platform();
};

} // namespace duckdb
