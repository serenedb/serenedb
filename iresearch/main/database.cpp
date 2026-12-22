#include "iresearch/main/database.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/arrow/arrow_type_extension.hpp"
#include "iresearch/main/profiler/metrics_manager.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/http/client.hpp"
#include "iresearch/common/virtual_file_system.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/common/types/type_manager.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection_manager.hpp"
#include "iresearch/main/database_file_opener.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/external_resource_type_registry.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/database_path_and_type.hpp"
#include "iresearch/main/error_manager.hpp"
#include "iresearch/main/result_set_manager.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/common/memory_file_system.hpp"
#include "iresearch/common/open_file_info.hpp"
#include "iresearch/common/path.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache.hpp"
#include "iresearch/storage/external_file_cache/external_file_cache_util.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/storage/shared_object_cache.hpp"
#include "iresearch/storage/standard_buffer_manager.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/transaction/transaction_manager.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <ranges>

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/main/connection.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

DBConfig::DBConfig() {
	type_manager = std::make_unique<TypeManager>();
	error_manager = std::make_unique<ErrorManager>();
	secret_manager = std::make_unique<SecretManager>();
}

DBConfig::~DBConfig() {
}

DatabaseInstance::DatabaseInstance() : db_validity(*this, ValidChecker::Scope::DATABASE) {
	config.is_user_config = false;
}

DatabaseInstance::~DatabaseInstance() {
	// destroy all attached databases
	if (db_manager) {
		db_manager->ResetDatabases();
	}
	// destroy child elements
	connection_manager.reset();
	object_cache.reset();
	shared_object_cache.reset();
	if (external_file_cache) {
		external_file_cache->StopFetching();
	}
	scheduler.reset();
	db_manager.reset();

	// stop the log manager, after this point Logger calls are unsafe.
	log_manager.reset();

	if (memory_file_system) {
		memory_file_system->Clear();
	}
	external_file_cache.reset();
	result_set_manager.reset();

	buffer_manager.reset();

	// flush allocations and disable the background thread
	config.block_allocator->FlushAll();
	Allocator::SetBackgroundThreads(false);
}

DatabaseInstance &DatabaseInstance::GetDatabase(ClientContext &context) {
	return *context.db;
}

DatabaseManager &DatabaseInstance::GetDatabaseManager() {
	if (!db_manager) {
		throw InternalException("Missing DB manager");
	}
	return *db_manager;
}

ExternalResourceTypeRegistry &DatabaseInstance::GetExternalResourceTypeRegistry() {
	if (!external_resource_type_registry) {
		throw InternalException("Missing external resource type registry");
	}
	return *external_resource_type_registry;
}

ExternalResourcesManager &DatabaseInstance::GetExternalResourcesManager() {
	if (!external_resources_manager) {
		throw InternalException("Missing external resources manager");
	}
	return *external_resources_manager;
}

Catalog &Catalog::GetSystemCatalog(DatabaseInstance &db) {
	return db.GetDatabaseManager().GetSystemCatalog();
}

FileSystem &FileSystem::GetFileSystem(DatabaseInstance &db) {
	return db.GetFileSystem();
}

FileSystem &FileSystem::GetLocal(DatabaseInstance &db) {
	return db.GetLocalFileSystem();
}

BlockAllocator &BlockAllocator::Get(DatabaseInstance &db) {
	return *db.config.block_allocator;
}

BufferManager &BufferManager::GetBufferManager(DatabaseInstance &db) {
	return db.GetBufferManager();
}

Allocator &BufferAllocator::Get(DatabaseInstance &db) {
	return db.GetBufferManager().GetBufferAllocator();
}

TaskScheduler &TaskScheduler::GetScheduler(DatabaseInstance &db) {
	return db.GetScheduler();
}

TaskScheduler &TaskScheduler::GetScheduler(ClientContext &context) {
	return context.db->GetScheduler();
}

DBConfig &DBConfig::GetConfig(DatabaseInstance &db) {
	return db.config;
}

ClientConfig &ClientConfig::GetConfig(ClientContext &context) {
	return context.config;
}

const DBConfig &DBConfig::GetConfig(const DatabaseInstance &db) {
	return db.config;
}

const ClientConfig &ClientConfig::GetConfig(const ClientContext &context) {
	return context.config;
}

TransactionManager &TransactionManager::Get(AttachedDatabase &db) {
	return db.GetTransactionManager();
}

ConnectionManager &ConnectionManager::Get(DatabaseInstance &db) {
	return db.GetConnectionManager();
}

ConnectionManager &ConnectionManager::Get(ClientContext &context) {
	return ConnectionManager::Get(DatabaseInstance::GetDatabase(context));
}

[[noreturn]] static void RefuseDuckDBDatabase(const std::string &path) {
	if (DBConfig::IsInMemoryDatabase(path.c_str())) {
		throw NotImplementedException("Cannot attach \"%s\": DuckDB in-memory databases are not supported", path);
	}
	throw NotImplementedException("Cannot open \"%s\": DuckDB database files are not supported", path);
}

std::shared_ptr<AttachedDatabase> DatabaseInstance::CreateAttachedDatabase(ClientContext &context, AttachInfo &info,
                                                                      AttachOptions &options) {
	auto &catalog = Catalog::GetSystemCatalog(*this);

	if (options.create_catalog) {
		return std::make_shared<AttachedDatabase>(*this, catalog, info.name, options);
	}
	if (!options.db_type.empty()) {
		// Find the storage extension for this database file.
		auto storage_extension = StorageExtension::Find(options.db_type);
		if (!storage_extension) {
			throw BinderException("Unrecognized storage type \"%s\"", options.db_type);
		}

		if (storage_extension->attach != nullptr && storage_extension->create_transaction_manager != nullptr) {
			return std::make_shared<AttachedDatabase>(*this, catalog, *storage_extension, context, info.name, info,
			                                         options);
		}
	}
	RefuseDuckDBDatabase(info.path);
}

void DatabaseInstance::InitializeEmpty(DBConfig *user_config) {
	InitializeInstance(nullptr, user_config);
	StartScheduler();
}

void DatabaseInstance::StartScheduler() {
	scheduler->SetThreads(config.options.maximum_threads, Settings::Get<ExternalThreadsSetting>(config));
	scheduler->SetAsyncThreads(DBConfig::GetSystemMaxAsyncThreads(*config.file_system));
	scheduler->RelaunchThreads();
}

void DatabaseInstance::InitializeInstance(const char *database_path, DBConfig *user_config) {
	DBConfig default_config;
	DBConfig *config_ptr = &default_config;
	if (user_config) {
		config_ptr = user_config;
	}

	Configure(*config_ptr, database_path);

	db_file_system = std::make_unique<DatabaseFileSystem>(*this, true);
	internal_file_system = std::make_unique<DatabaseFileSystem>(*this, false);
	local_db_file_system = std::make_unique<LocalDatabaseFileSystem>(*this);
	auto &local_files = GetLocalFiles();
	local_files.SetSyncMode(Settings::Get<FsyncModeSetting>(config));
	local_files.SetDebugDelay(Settings::Get<DebugLocalFileSystemDelayMsSetting>(config));
	db_manager = std::make_unique<DatabaseManager>(*this);
	external_resource_type_registry = std::make_unique<ExternalResourceTypeRegistry>();
	external_resources_manager = std::make_unique<ExternalResourcesManager>();
	buffer_manager = std::make_unique<StandardBufferManager>(*config.buffer_pool, *db_file_system,
	                                                         config.options.temporary_directory);
	if (config.options.maximum_swap_space != DConstants::INVALID_INDEX) {
		buffer_manager->SetSwapLimit(config.options.maximum_swap_space);
	}
	buffer_manager->SetKeepsCopies(Settings::Get<ExternalFileCacheSpillSetting>(config));
	buffer_manager->SetCopyLimit(config.options.external_file_cache_spill_size);

	log_manager = std::make_unique<LogManager>(*this, LogConfig());
	log_manager->Initialize();

	metrics_manager = std::make_unique<MetricsManager>();

	scheduler = std::make_unique<TaskScheduler>(*config.block_allocator);
	scheduler->SetPinThreads(Settings::Get<PinThreadsSetting>(config));
	scheduler->SetFlushThreshold(
	    StringUtil::ParseFormattedBytes(Settings::Get<AllocatorFlushThresholdSetting>(config)));
	external_file_cache = std::make_unique<ExternalFileCache>(*buffer_manager, *scheduler);
	if (memory_file_system) {
		memory_file_system->UseCache(*external_file_cache);
	}
	external_file_cache->SetEnabled(Settings::Get<EnableExternalFileCacheSetting>(config));
	external_file_cache->SetBlockSize(Settings::Get<ExternalFileCacheRemoteMinBlockSizeSetting>(config));
	external_file_cache->SetRemotePieceSize(Settings::Get<ExternalFileCacheRemoteMaxBlockSizeSetting>(config));
	external_file_cache->SetLocalPieceSize(Settings::Get<ExternalFileCacheLocalMaxBlockSizeSetting>(config));
	result_set_manager = std::make_unique<ResultSetManager>(*this);

	object_cache =
	    std::make_unique<ObjectCache>(ObjectCache::DefaultMaxMemory(config.options.maximum_memory), *config.buffer_pool);
	config.buffer_pool->SetObjectCache(object_cache.get());
	shared_object_cache = std::make_unique<SharedObjectCache>(config.buffer_pool);
	connection_manager = std::make_unique<ConnectionManager>();

	// initialize the secret manager
	config.secret_manager->Initialize(*this);

	// initialize the system catalog
	db_manager->InitializeSystemCatalog();
	if (config.create_internal_catalog) {
		RegisterBuiltins();
	}

	// resolve the type of the database we are opening
	auto &fs = FileSystem::GetFileSystem(*this);
	DBPathAndType::ResolveDatabaseType(fs, config.options.database_path, config.options.database_type);

	if (!config.options.database_type.empty() && !StorageExtension::Find(config.options.database_type)) {
		throw BinderException("Unrecognized storage type \"%s\"", config.options.database_type);
	}
}

std::shared_ptr<DuckDB> DuckDB::CreateEmpty(DBConfig *config) {
	auto instance = std::make_shared<DatabaseInstance>();
	instance->InitializeEmpty(config);
	return std::make_shared<DuckDB>(*instance);
}

DuckDB::DuckDB(DatabaseInstance &instance_p) : instance(instance_p.shared_from_this()) {
}

DuckDB::~DuckDB() {
}

SecretManager &DatabaseInstance::GetSecretManager() {
	return *config.secret_manager;
}

BufferManager &DatabaseInstance::GetBufferManager() {
	return *buffer_manager;
}

BufferPool &DatabaseInstance::GetBufferPool() const {
	return *config.buffer_pool;
}

DatabaseManager &DatabaseManager::Get(DatabaseInstance &db) {
	return db.GetDatabaseManager();
}

DatabaseManager &DatabaseManager::Get(ClientContext &db) {
	return DatabaseManager::Get(*db.db);
}

TaskScheduler &DatabaseInstance::GetScheduler() {
	return *scheduler;
}

SharedObjectCache &DatabaseInstance::GetSharedObjectCache() {
	return *shared_object_cache;
}

ObjectCache &DatabaseInstance::GetObjectCache() {
	return *object_cache;
}

ObjectCache &ObjectCache::GetObjectCache(ClientContext &context) {
	return context.db->GetObjectCache();
}

FileSystem &DatabaseInstance::GetFileSystem() {
	return *db_file_system;
}

FileSystem &DatabaseInstance::GetInternalFileSystem() {
	return *internal_file_system;
}

FileSystem &DatabaseInstance::GetLocalFileSystem() {
	return *local_db_file_system;
}

LocalFileSystem &DatabaseInstance::GetLocalFiles() {
	return local_db_file_system->Unwrap();
}

void DatabaseFileSystem::ForgetRemoteFile(const std::string &path) {
	if (ExternalFileCache::IsRemote(path)) {
		ExternalFileCache::Get(db).ForgetFile(path);
	}
}

std::shared_ptr<InputFile> DatabaseFileSystem::OpenBlockFile(const std::string &path,
                                                        optional_ptr<const WrittenFile> written) {
	if (!ExternalFileCache::IsRemote(path)) {
		return OpenerFileSystem::OpenBlockFile(path, written);
	}
	auto &cache = ExternalFileCache::Get(db);
	const auto flags = FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS;
	OpenFileInfo file(path);
	file.extended_info = std::make_shared<ExtendedOpenFileInfo>();
	auto &options = file.extended_info->options;
	options.emplace("validate_external_file_cache", Value::BOOLEAN(false));
	ExternalFileCacheFileInfo known;
	bool versioned = cache.TryGetFile(path, known) && !known.validation.version_tag.empty();
	if (!versioned && written && !written->version_tag.empty()) {
		known = ExternalFileCacheFileInfo();
		known.validation.file_size = written->size;
		known.validation.version_tag = written->version_tag;
		known.recorded = written->recorded;
		versioned = true;
	}
	if (versioned) {
		if (known.recorded) {
			options.emplace("recorded_version", Value::BOOLEAN(true));
		}
		file.extended_info->file_size = known.validation.file_size;
		file.extended_info->etag = known.validation.version_tag;
		file.extended_info->last_modified = known.validation.last_modified;
		return cache.OpenFile(path, known, false, OpenFile(file, flags));
	}
	std::shared_ptr<FileHandle> handle = OpenFile(file, flags);
	ExternalFileCacheFileInfo info;
	info.validation = ExternalFileCacheUtil::GetValidationInfo(*handle);
	info.can_seek = handle->CanSeek();
	info.on_disk = handle->OnDiskFile();
	return cache.OpenFile(path, info, false, std::move(handle));
}

namespace {

//! The remote files being written and the bytes written to them
std::atomic<idx_t> pending_upload_files {0};
std::atomic<idx_t> pending_upload_bytes {0};

class HeldBlock final : public FileWriteHold {
public:
	explicit HeldBlock(FilePin pin_p) : pin(std::move(pin_p)) {
	}

private:
	FilePin pin;
};

//! Uploads a remote file. With [file] it keeps the bytes in the cache blocks they are written into, which the
//! file's readers read once it closes; a window that gets no block uploads its bytes without the cache, as does the
//! rest of the file
class RemoteFileWriter final : public FileWriter {
public:
	RemoteFileWriter(std::unique_ptr<FileHandle> handle_p, std::shared_ptr<InputFile> file) : handle(std::move(handle_p)) {
		if (file) {
			appender.emplace(std::move(file));
		}
		pending_upload_files.fetch_add(1, std::memory_order_relaxed);
	}
	~RemoteFileWriter() override {
		RemoteFileWriter::Abort();
	}

	FileWriteWindow Window() override {
		if (appender) {
			try {
				SDB_IF_FAILURE("remote_write_cache_block") {
					if (appender->Size() > 0) {
						throw OutOfMemoryException("Injected failure to get an external file cache block");
					}
				}
				window = appender->Window();
				return window;
			} catch (const OutOfMemoryException &) {
				appender->Abandon();
				appender.reset();
			}
		}
		if (!buffer) {
			buffer = std::make_unique_for_overwrite<data_t[]>(ExternalFileCache::DEFAULT_BLOCK_SIZE);
		}
		window = {buffer.get(), ExternalFileCache::DEFAULT_BLOCK_SIZE};
		return window;
	}

	void Commit(idx_t nr_bytes, uint32_t crc32c) override {
		D_ASSERT(nr_bytes <= window.size);
		if (nr_bytes == 0) {
			return;
		}
		if (appender) {
			handle->file_system.WriteHeld(*handle, window.data, nr_bytes, size, crc32c,
			                              std::make_unique<HeldBlock>(appender->ShareWindow(nr_bytes)));
			appender->Commit(nr_bytes);
		} else {
			handle->Write(QueryContext(), window.data, nr_bytes, size);
		}
		Written(nr_bytes);
		window = {window.data + nr_bytes, window.size - nr_bytes};
	}

	bool Append(const_data_ptr_t data, idx_t nr_bytes) override {
		if (appender) {
			return false;
		}
		handle->Write(QueryContext(), const_cast<data_ptr_t>(data), nr_bytes, size); // NOLINT: wrong API in Write
		Written(nr_bytes);
		return true;
	}

	std::string Close() override {
		if (!handle) {
			return {};
		}
		handle->Close();
		auto &fs = handle->file_system;
		auto version_tag = fs.GetVersionTag(*handle);
		if (appender) {
			try {
				appender->Finish(version_tag, fs.GetLastModifiedTime(*handle));
			} catch (std::exception &) {
				appender->Abandon();
			}
			appender.reset();
		}
		Finished();
		return version_tag;
	}

	void Abort() noexcept override {
		if (!handle) {
			return;
		}
		try {
			if (appender) {
				appender->Abandon();
			}
		} catch (std::exception &) { // NOLINT
		}
		appender.reset();
		try {
			handle->AbortWrite();
		} catch (std::exception &) { // NOLINT
		}
		Finished();
	}

private:
	void Written(idx_t nr_bytes) {
		size += nr_bytes;
		pending_upload_bytes.fetch_add(nr_bytes, std::memory_order_relaxed);
	}
	//! The upload ended, completed or not
	void Finished() noexcept {
		handle.reset();
		pending_upload_files.fetch_sub(1, std::memory_order_relaxed);
		pending_upload_bytes.fetch_sub(size, std::memory_order_relaxed);
	}

private:
	std::unique_ptr<FileHandle> handle;
	std::optional<ExternalFileCacheAppender> appender;
	//! The window of a write that got no block
	std::unique_ptr<data_t[]> buffer;
	FileWriteWindow window;
	idx_t size = 0;
};

} // namespace

std::unique_ptr<FileWriter> DatabaseFileSystem::OpenFileWriter(const std::string &path, optional_ptr<FileOpener> opener) {
	if (!ExternalFileCache::IsRemote(path)) {
		return OpenerFileSystem::OpenFileWriter(path, opener);
	}
	auto handle = OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	auto &cache = ExternalFileCache::Get(db);
	std::shared_ptr<InputFile> cached;
	if (cache.IsEnabled()) {
		cached = cache.CreateWrittenFile(path);
	}
	return std::make_unique<RemoteFileWriter>(std::move(handle), std::move(cached));
}

PendingUploads DatabaseFileSystem::GetPendingUploads() {
	return {pending_upload_files.load(std::memory_order_relaxed), pending_upload_bytes.load(std::memory_order_relaxed)};
}

std::unique_ptr<FileHandle> DatabaseFileSystem::OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
                                                            optional_ptr<FileOpener> opener) {
	if (flags.OpenForWriting()) {
		ForgetRemoteFile(file.path);
	}
	return OpenerFileSystem::OpenFileExtended(file, flags, opener);
}

void DatabaseFileSystem::MoveFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	OpenerFileSystem::MoveFile(source, target, opener);
	ForgetRemoteFile(source);
	ForgetRemoteFile(target);
}

void DatabaseFileSystem::CopyFile(const std::string &source, const std::string &target, optional_ptr<FileOpener> opener) {
	OpenerFileSystem::CopyFile(source, target, opener);
	ForgetRemoteFile(target);
}

void DatabaseFileSystem::RemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	OpenerFileSystem::RemoveFile(filename, opener);
	ForgetRemoteFile(filename);
}

bool DatabaseFileSystem::TryRemoveFile(const std::string &filename, optional_ptr<FileOpener> opener) {
	if (!OpenerFileSystem::TryRemoveFile(filename, opener)) {
		return false;
	}
	ForgetRemoteFile(filename);
	return true;
}

void DatabaseFileSystem::RemoveFiles(const std::vector<std::string> &filenames, optional_ptr<FileOpener> opener) {
	// a removal that fails part way has removed some of the files: their cached blocks go either way
	absl::Cleanup forget = [&] {
		for (const auto &filename : filenames) {
			ForgetRemoteFile(filename);
		}
	};
	OpenerFileSystem::RemoveFiles(filenames, opener);
}

bool DatabaseFileSystem::RemoveDirectoryExtended(const std::string &directory, const RemoveDirectoryOptions &options,
                                                 optional_ptr<FileOpener> opener) {
	const auto removed = OpenerFileSystem::RemoveDirectoryExtended(directory, options, opener);
	if (ExternalFileCache::IsRemote(directory)) {
		ExternalFileCache::Get(db).ForgetDirectory(directory);
	}
	return removed;
}

static LocalFileSystem &ResolveLocalFileSystem(DatabaseInstance &db, std::unique_ptr<LocalFileSystem> &owned) {
	auto &vfs = static_cast<VirtualFileSystem &>(*db.config.file_system);
	auto &default_fs = vfs.GetDefaultFileSystem();
	if (default_fs.IsLocalFileSystem()) {
		return default_fs.Cast<LocalFileSystem>();
	}
	owned = std::make_unique<LocalFileSystem>();
	return *owned;
}

LocalDatabaseFileSystem::LocalDatabaseFileSystem(DatabaseInstance &db_p)
    : db(db_p), local_fs(ResolveLocalFileSystem(db_p, owned_file_system)), database_opener(db_p) {
}

FileSystem &LocalDatabaseFileSystem::GetFileSystem() const {
	if (db.config.file_system->SubSystemIsDisabled(local_fs.GetName())) {
		throw PermissionException("File system %s has been disabled by configuration", local_fs.GetName());
	}
	return local_fs;
}

ExternalFileCache &DatabaseInstance::GetExternalFileCache() {
	return *external_file_cache;
}

ExternalFileCache &ExternalFileCache::Get(DatabaseInstance &db) {
	return db.GetExternalFileCache();
}

ExternalFileCache &ExternalFileCache::Get(ClientContext &context) {
	return context.db->GetExternalFileCache();
}

ResultSetManager &DatabaseInstance::GetResultSetManager() {
	return *result_set_manager;
}

void DatabaseInstance::PublishSecurity(std::shared_ptr<const SecuritySnapshot> snapshot, idx_t catalog_version) {
	absl::MutexLock guard(security_lock);
	if (security && catalog_version <= security_version) {
		return;
	}
	security_version = catalog_version;
	current_security.store(snapshot.get(), std::memory_order_release);
	security = std::move(snapshot);
}

bool DatabaseInstance::SecurityCurrent(idx_t catalog_version) const {
	absl::MutexLock guard(security_lock);
	return security && security_version >= catalog_version;
}

std::shared_ptr<const SecuritySnapshot> DatabaseInstance::GetSecurity() const {
	absl::MutexLock guard(security_lock);
	return security;
}

ConnectionManager &DatabaseInstance::GetConnectionManager() {
	return *connection_manager;
}

Allocator &Allocator::Get(ClientContext &context) {
	return Allocator::Get(*context.db);
}

Allocator &Allocator::Get(DatabaseInstance &db) {
	return *db.config.allocator;
}

void DataChunk::Initialize(ClientContext &context, std::span<const LogicalType> types, idx_t capacity) {
	Initialize(Allocator::Get(context), types, capacity);
}

void DataChunk::Initialize(ClientContext &context, std::span<const LogicalType> types,
                           const std::vector<bool> &initialize, idx_t capacity) {
	Initialize(Allocator::Get(context), types, initialize, capacity);
}

void DataChunk::Verify(DatabaseInstance &db) {
	Verify(db.config.options.storage_compatibility);
}

void DataChunk::Verify(std::shared_ptr<DatabaseInstance> &db) {
	if (db) {
		Verify(*db);
	} else {
		Verify();
	}
}

void DataChunk::Verify(ClientContext &context) {
	Verify(*context.db);
}

void DataChunk::Verify(optional_ptr<ClientContext> context) {
	if (context) {
		Verify(*context);
	} else {
		Verify();
	}
}

void DatabaseInstance::Configure(DBConfig &new_config, const char *database_path) {
	config.options = new_config.options;
	config.user_settings = new_config.user_settings;

	if (database_path) {
		config.options.database_path = database_path;
	} else {
		config.options.database_path.clear();
	}

	if (new_config.options.temporary_directory.empty()) {
		config.SetDefaultTempDirectory();
	}

	if (new_config.options.http_proxy.empty()) {
		HTTPProxySetting::ResetGlobal(this, config);
	}

	if (config.options.access_mode == AccessMode::UNDEFINED) {
		config.options.access_mode = AccessMode::READ_WRITE;
	}
	if (new_config.file_system) {
		config.file_system = std::move(new_config.file_system);
	} else {
		config.file_system = std::make_unique<VirtualFileSystem>(FileSystem::CreateLocal());
		auto memory_fs = std::make_unique<MemoryFileSystem>();
		memory_file_system = memory_fs.get();
		config.file_system->RegisterSubSystem(std::move(memory_fs));
	}
	irs::http::SetPoolCapacity(config.GetHTTPPoolCapacity(Settings::Get<AsyncThreadsSetting>(config)));
	if (database_path && !Settings::Get<EnableExternalAccessSetting>(*this)) {
		config.AddAllowedDatabasePath(database_path);
		if (!config.options.temporary_directory.empty()) {
			config.AddAllowedDirectory(config.options.temporary_directory);
		}
	}
	if (new_config.secret_manager) {
		config.secret_manager = std::move(new_config.secret_manager);
	}
	if (config.options.maximum_memory == DConstants::INVALID_INDEX) {
		config.SetDefaultMaxMemory();
	}
	if (new_config.options.maximum_threads == DConstants::INVALID_INDEX) {
		config.options.maximum_threads =
		    MinValue<idx_t>(config.GetSystemMaxThreads(*config.file_system), TaskScheduler::MAX_WORKERS);
	}
	config.allocator = std::move(new_config.allocator);
	if (!config.allocator) {
		config.allocator = std::make_unique<Allocator>();
	}
	config.block_allocator = std::move(new_config.block_allocator);
	if (!config.block_allocator) {
		auto default_block_size = Settings::Get<DefaultBlockSizeSetting>(config);
		config.block_allocator = std::make_unique<BlockAllocator>(
		    *config.allocator, default_block_size, DBConfig::GetSystemAvailableMemory(*config.file_system) * 8 / 10,
		    config.options.block_allocator_size);
	}
	config.hidden_settings = std::move(new_config.hidden_settings);
	config.credential_settings = std::move(new_config.credential_settings);

	config.error_manager = std::move(new_config.error_manager);
	if (!config.error_manager) {
		config.error_manager = std::make_unique<ErrorManager>();
	}
	if (!config.default_allocator) {
		config.default_allocator = Allocator::DefaultAllocatorReference();
	}
	if (new_config.buffer_pool) {
		config.buffer_pool = std::move(new_config.buffer_pool);
	} else {
		config.buffer_pool = std::make_shared<BufferPool>(*config.block_allocator, config.options.maximum_memory,
		                                                 config.options.allocator_bulk_deallocation_flush_threshold,
		                                                 config.options.external_file_cache_min_memory);
	}
	config.create_internal_catalog = new_config.create_internal_catalog;
	config.create_client_context = new_config.create_client_context;
	config.create_secret_storage = new_config.create_secret_storage;
	config.copy_to_written_type = new_config.copy_to_written_type;
	config.create_postgres_decoder = new_config.create_postgres_decoder;
}

DBConfig &DBConfig::GetConfig(ClientContext &context) {
	return context.db->config;
}

const DBConfig &DBConfig::GetConfig(const ClientContext &context) {
	return context.db->config;
}

SettingLookupResult DatabaseInstance::TryGetCurrentSetting(const Identifier &key, Value &result) const {
	// check the session values
	auto &db_config = DBConfig::GetConfig(*this);
	return db_config.TryGetCurrentSetting(key, result);
}

ValidChecker &DatabaseInstance::GetValidChecker() {
	return db_validity;
}

LogManager &DatabaseInstance::GetLogManager() const {
	return *log_manager;
}

MetricsManager &DatabaseInstance::GetMetricsManager() {
	return *metrics_manager;
}

ValidChecker &ValidChecker::Get(DatabaseInstance &db) {
	return db.GetValidChecker();
}

} // namespace duckdb
