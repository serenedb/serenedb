#include "iresearch/main/database.hpp"
#include "iresearch/common/multi_file/multi_file_list.hpp"
#include "iresearch/common/arrow/arrow_type_extension.hpp"
#include "iresearch/main/profiler/metrics_manager.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/main/http/http_util.hpp"
#include "iresearch/main/http/http_transport_manager.hpp"
#include "iresearch/main/extension/external_extension_provider.hpp"
#include "iresearch/common/virtual_file_system.hpp"
#include "iresearch/common/local_file_system.hpp"
#include "iresearch/execution/index/index_type_set.hpp"
#include "iresearch/execution/operator/helper/physical_set.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/common/types/type_manager.hpp"
#include "iresearch/function/compression_function.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/capi/extension_api.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection_manager.hpp"
#include "iresearch/main/database_file_opener.hpp"
#include "iresearch/main/database_file_path_manager.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/main/external_resource_type_registry.hpp"
#include "iresearch/main/external_resources_manager.hpp"
#include "iresearch/main/database_path_and_type.hpp"
#include "iresearch/main/db_instance_cache.hpp"
#include "iresearch/main/error_manager.hpp"
#include "iresearch/main/extension_helper.hpp"
#include "iresearch/main/result_set_manager.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parser/parsed_data/attach_info.hpp"
#include "iresearch/planner/collation_binding.hpp"
#include "iresearch/planner/extension_callback.hpp"
#include "iresearch/storage/block_allocator.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/compression/empty_validity.hpp"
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
#include "iresearch/storage/storage_manager.hpp"
#include "iresearch/transaction/transaction_manager.hpp"
#include "mbedtls_wrapper.hpp"

#include <absl/cleanup/cleanup.h>

#ifndef DUCKDB_NO_THREADS
#include "iresearch/common/thread.hpp"
#endif

namespace duckdb {

DBConfig::DBConfig() {
	compression_functions = make_uniq<CompressionFunctionSet>();
	encoding_functions = make_uniq<EncodingFunctionSet>();
	encoding_functions->Initialize(*this);
	arrow_extensions = make_uniq<ArrowTypeExtensionSet>();
	arrow_extensions->Initialize(*this);
	type_manager = make_uniq<TypeManager>(*this);
	collation_bindings = make_uniq<CollationBinding>();
	index_types = make_uniq<IndexTypeSet>();
	error_manager = make_uniq<ErrorManager>();
	secret_manager = make_uniq<SecretManager>();
	http_transport_manager = HTTPTransportManager::Create(make_shared_ptr<HTTPUtil>());
	external_extension_provider = make_shared_ptr<ExternalExtensionProvider>();
	callback_manager = make_uniq<ExtensionCallbackManager>();
}

DBConfig::DBConfig(bool read_only) : DBConfig::DBConfig() {
	if (read_only) {
		options.access_mode = AccessMode::READ_ONLY;
	}
}

DBConfig::DBConfig(const identifier_map_t<Value> &config_dict, bool read_only) : DBConfig::DBConfig(read_only) {
	SetOptionsByName(config_dict);
}

DBConfig::~DBConfig() {
}

DatabaseInstance::DatabaseInstance() : db_validity(*this, ValidChecker::Scope::DATABASE) {
	config.is_user_config = false;
	create_api_v1 = nullptr;
	invoke_capi_v2 = nullptr;
}

DatabaseInstance::~DatabaseInstance() {
	// destroy all attached databases
	if (db_manager) {
		db_manager->ResetDatabases();
	}
	config.http_transport_manager->Close();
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
	// after all destruction is complete clear the cache entry
	config.db_cache_entry.reset();
}

DatabaseInstance &DatabaseInstance::GetDatabase(ClientContext &context) {
	return *context.db;
}

const DatabaseInstance &DatabaseInstance::GetDatabase(const ClientContext &context) {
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

Catalog &Catalog::GetCatalog(AttachedDatabase &db) {
	return db.GetCatalog();
}

FileSystem &FileSystem::GetFileSystem(DatabaseInstance &db) {
	return db.GetFileSystem();
}

FileSystem &FileSystem::GetLocal(DatabaseInstance &db) {
	return db.GetLocalFileSystem();
}

FileSystem &FileSystem::Get(AttachedDatabase &db) {
	return FileSystem::GetFileSystem(db.GetDatabase());
}

DBConfig &DBConfig::GetConfig(DatabaseInstance &db) {
	return db.config;
}

ClientConfig &ClientConfig::GetConfig(ClientContext &context) {
	return context.config;
}

DBConfig &DBConfig::Get(AttachedDatabase &db) {
	return DBConfig::GetConfig(db.GetDatabase());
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

shared_ptr<AttachedDatabase> DatabaseInstance::CreateAttachedDatabase(ClientContext &context, AttachInfo &info,
                                                                      AttachOptions &options) {
	shared_ptr<AttachedDatabase> attached_database;
	auto &catalog = Catalog::GetSystemCatalog(*this);

	if (options.create_catalog) {
		return make_shared_ptr<AttachedDatabase>(*this, catalog, info.name, options);
	}
	if (!options.db_type.empty()) {
		// Find the storage extension for this database file.
		auto extension_name = ExtensionHelper::ApplyExtensionAlias(options.db_type);
		auto storage_extension = StorageExtension::Find(config, extension_name);
		if (!storage_extension) {
			throw BinderException("Unrecognized storage type \"%s\"", options.db_type);
		}

		if (storage_extension->attach != nullptr && storage_extension->create_transaction_manager != nullptr) {
			// Use the storage extension to create the initial database.
			attached_database = make_shared_ptr<AttachedDatabase>(*this, catalog, *storage_extension, context,
			                                                      info.name, info, options);
			return attached_database;
		}

		attached_database = make_shared_ptr<AttachedDatabase>(*this, catalog, info.name, info.path, options);
		return attached_database;
	}

	// An empty db_type defaults to a duckdb database file.
	attached_database = make_shared_ptr<AttachedDatabase>(*this, catalog, info.name, info.path, options);
	return attached_database;
}

void DatabaseInstance::CreateMainDatabase() {
	AttachInfo info;
	info.name = AttachedDatabase::ExtractDatabaseName(*this, config.options.database_path);
	info.path = config.options.database_path;

	Connection con(*this);
	con.BeginTransaction();
	AttachOptions options(config.options);
	options.options = config.options.main_database_options;
	options.is_main_database = true;
	db_manager->AttachDatabase(*con.context, info, options);
	con.Commit();
}

static void ThrowExtensionSetUnrecognizedOptions(const identifier_map_t<Value> &unrecognized_options) {
	D_ASSERT(!unrecognized_options.empty());

	vector<duckdb::Identifier> options;
	for (auto &kv : unrecognized_options) {
		options.push_back(kv.first);
	}
	auto concatenated = StringUtil::Join(options, ", ");
	throw InvalidInputException("The following options were not recognized: " + concatenated);
}

void DatabaseInstance::LoadExtensionSettings() {
	// copy the map, to protect against modifications during
	auto unrecognized_options_copy = config.options.unrecognized_options;

	if (Settings::Get<AutoloadKnownExtensionsSetting>(*this)) {
		if (unrecognized_options_copy.empty()) {
			// Nothing to do
			return;
		}

		Connection con(*this);
		con.BeginTransaction();

		for (auto &option : unrecognized_options_copy) {
			auto &name = option.first;
			auto &value = option.second;

			auto extension_name = ExtensionHelper::FindExtensionInEntries(name, EXTENSION_SETTINGS);
			if (extension_name.empty()) {
				continue;
			}
			if (!ExtensionHelper::TryAutoLoadExtension(*this, extension_name)) {
				throw InvalidInputException(
				    "To set the %s setting, the %s extension needs to be loaded. But it could not be autoloaded.", name,
				    extension_name);
			}
			ExtensionOption extension_option;
			if (!config.TryGetExtensionOption(name, extension_option)) {
				throw InternalException("Extension %s did not provide the %s config setting", extension_name, name);
			}
			// if the extension provided the option, it should no longer be unrecognized.
			D_ASSERT(config.options.unrecognized_options.find(name) == config.options.unrecognized_options.end());
			auto &context = *con.context;
			PhysicalSet::SetExtensionVariable(context, extension_option, name, SetScope::GLOBAL, value);
		}

		con.Commit();
	}
	if (!config.options.unrecognized_options.empty()) {
		ThrowExtensionSetUnrecognizedOptions(config.options.unrecognized_options);
	}
}

static duckdb_ext_api_v1 CreateAPIv1Wrapper() {
	return CreateAPIv1();
}

void DatabaseInstance::Initialize(const char *database_path, DBConfig *user_config) {
	InitializeInstance(database_path, user_config);
	if (!db_manager->HasAttachedDatabase()) {
		CreateMainDatabase();
	}
	// The main database is the default; a storage extension may have attached it during startup instead.
	optional_ptr<AttachedDatabase> main_database;
	for (auto &attached : db_manager->GetDatabases()) {
		if (attached->IsSystem()) {
			continue;
		}
		if (!main_database || attached->oid < main_database->oid) {
			main_database = attached.get();
		}
	}
	db_manager->SetDefaultDatabase(main_database->GetName());
	StartScheduler();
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
	// publish what this binary links, unless the config already carries a set handed to us
	ExtensionHelper::RegisterLinkedExtensions(config);
	for (auto &linked : config.linked_extensions) {
		if (linked.database_callback) {
			linked.database_callback(*this);
		}
	}

	create_api_v1 = CreateAPIv1Wrapper;
	invoke_capi_v2 = InvokeCAPIV2Entrypoint;

	db_file_system = make_uniq<DatabaseFileSystem>(*this, true);
	internal_file_system = make_uniq<DatabaseFileSystem>(*this, false);
	local_db_file_system = make_uniq<LocalDatabaseFileSystem>(*this);
	db_manager = make_uniq<DatabaseManager>(*this);
	external_resource_type_registry = make_uniq<ExternalResourceTypeRegistry>();
	external_resources_manager = make_uniq<ExternalResourcesManager>();
	if (config.buffer_manager) {
		buffer_manager = config.buffer_manager;
	} else {
		buffer_manager = make_uniq<StandardBufferManager>(*this, config.options.temporary_directory);
	}

	log_manager = make_uniq<LogManager>(*this, LogConfig());
	log_manager->Initialize();

	metrics_manager = make_uniq<MetricsManager>();

	external_file_cache = make_uniq<ExternalFileCache>(*this);
	external_file_cache->SetEnabled(Settings::Get<EnableExternalFileCacheSetting>(config));
	result_set_manager = make_uniq<ResultSetManager>(*this);

	scheduler = make_uniq<TaskScheduler>(*this);
	object_cache =
	    make_uniq<ObjectCache>(ObjectCache::DefaultMaxMemory(config.options.maximum_memory), *config.buffer_pool);
	config.buffer_pool->SetObjectCache(object_cache.get());
	shared_object_cache = make_uniq<SharedObjectCache>(config.buffer_pool);
	connection_manager = make_uniq<ConnectionManager>();
	extension_manager = make_uniq<ExtensionManager>(*this);

	// initialize the secret manager
	config.secret_manager->Initialize(*this);

	// initialize the system catalog
	db_manager->InitializeSystemCatalog();

	// resolve the type of the database we are opening
	auto &fs = FileSystem::GetFileSystem(*this);
	DBPathAndType::ResolveDatabaseType(fs, config.options.database_path, config.options.database_type);

	if (!config.options.database_type.empty() && !StringUtil::CIEquals(config.options.database_type, "duckdb")) {
		// if we are opening an extension database - load the extension
		if (!config.file_system) {
			throw InternalException("No file system!?");
		}
		auto storage_extension = StorageExtension::Find(config, config.options.database_type);
		if (!storage_extension) {
			ExtensionHelper::LoadExternalExtension(*this, *config.file_system, {config.options.database_type});
		}
	}

	LoadExtensionSettings();
}

DuckDB::DuckDB(const char *path, DBConfig *new_config) : instance(make_shared_ptr<DatabaseInstance>()) {
	instance->Initialize(path, new_config);
	if (instance->config.options.load_extensions) {
		ExtensionHelper::LoadAllExtensions(*this);
	}
	instance->db_manager->FinalizeStartup();
}

DuckDB::DuckDB(const string &path, DBConfig *config) : DuckDB(path.c_str(), config) {
}

shared_ptr<DuckDB> DuckDB::CreateEmpty(DBConfig *config) {
	auto instance = make_shared_ptr<DatabaseInstance>();
	instance->InitializeEmpty(config);
	auto db = make_shared_ptr<DuckDB>(*instance);
	if (instance->config.options.load_extensions) {
		ExtensionHelper::LoadAllExtensions(*db);
	}
	return db;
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

const BufferManager &DatabaseInstance::GetBufferManager() const {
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

FileSystem &DatabaseInstance::GetFileSystem() {
	return *db_file_system;
}

FileSystem &DatabaseInstance::GetInternalFileSystem() {
	return *internal_file_system;
}

FileSystem &DatabaseInstance::GetLocalFileSystem() {
	return *local_db_file_system;
}

bool DatabaseFileSystem::IsRemote(std::string_view path) {
	return !path.starts_with(MemoryFileSystem::PREFIX) && Path::IsRemote(path);
}

void DatabaseFileSystem::ForgetRemoteFile(const string &path) {
	if (IsRemote(path)) {
		ExternalFileCache::Get(db).ForgetFile(path);
	}
}

shared_ptr<InputFile> DatabaseFileSystem::OpenBlockFile(const string &path) {
	if (!IsRemote(path)) {
		return OpenerFileSystem::OpenBlockFile(path);
	}
	auto &cache = ExternalFileCache::Get(db);
	const auto flags = FileFlags::FILE_FLAGS_READ | FileFlags::FILE_FLAGS_PARALLEL_ACCESS;
	ExternalFileCacheFileInfo known;
	if (cache.TryGetFile(path, known) && !known.validation.version_tag.empty()) {
		OpenFileInfo file(path);
		file.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
		auto &options = file.extended_info->options;
		options.emplace("file_size", Value::UBIGINT(known.validation.file_size.GetIndex()));
		options.emplace("etag", Value(known.validation.version_tag));
		options.emplace("last_modified", Value::TIMESTAMP(known.validation.last_modified));
		return cache.OpenFile(path, known, false, OpenFile(file, flags));
	}
	shared_ptr<FileHandle> handle = OpenFile(path, flags);
	ExternalFileCacheFileInfo info;
	info.validation = ExternalFileCacheUtil::GetValidationInfo(*handle);
	info.can_seek = handle->CanSeek();
	info.on_disk = handle->OnDiskFile();
	return cache.OpenFile(path, info, false, std::move(handle));
}

namespace {

//! The remote files being written and the bytes written to them
atomic<idx_t> pending_upload_files {0};
atomic<idx_t> pending_upload_bytes {0};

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
	RemoteFileWriter(unique_ptr<FileHandle> handle_p, shared_ptr<InputFile> file) : handle(std::move(handle_p)) {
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
			buffer = make_unsafe_uniq_array_uninitialized<data_t>(ExternalFileCache::DEFAULT_BLOCK_SIZE);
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
			                              make_uniq<HeldBlock>(appender->ShareWindow(nr_bytes)));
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

	void Close() override {
		if (!handle) {
			return;
		}
		handle->Close();
		if (appender) {
			auto &fs = handle->file_system;
			try {
				appender->Finish(fs.GetVersionTag(*handle), fs.GetLastModifiedTime(*handle));
			} catch (std::exception &) {
				appender->Abandon();
			}
			appender.reset();
		}
		Finished();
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
	unique_ptr<FileHandle> handle;
	optional<ExternalFileCacheAppender> appender;
	//! The window of a write that got no block
	unsafe_unique_array<data_t> buffer;
	FileWriteWindow window;
	idx_t size = 0;
};

} // namespace

unique_ptr<FileWriter> DatabaseFileSystem::OpenFileWriter(const string &path, optional_ptr<FileOpener> opener) {
	if (!IsRemote(path)) {
		return OpenerFileSystem::OpenFileWriter(path, opener);
	}
	auto handle = OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	auto &cache = ExternalFileCache::Get(db);
	shared_ptr<InputFile> cached;
	if (cache.IsEnabled()) {
		cached = cache.CreateWrittenFile(path);
	}
	return make_uniq<RemoteFileWriter>(std::move(handle), std::move(cached));
}

PendingUploads DatabaseFileSystem::GetPendingUploads() {
	return {pending_upload_files.load(std::memory_order_relaxed), pending_upload_bytes.load(std::memory_order_relaxed)};
}

unique_ptr<FileHandle> DatabaseFileSystem::OpenFileExtended(const OpenFileInfo &file, FileOpenFlags flags,
                                                            optional_ptr<FileOpener> opener) {
	if (flags.OpenForWriting()) {
		ForgetRemoteFile(file.path);
	}
	return OpenerFileSystem::OpenFileExtended(file, flags, opener);
}

void DatabaseFileSystem::MoveFile(const string &source, const string &target, optional_ptr<FileOpener> opener) {
	OpenerFileSystem::MoveFile(source, target, opener);
	ForgetRemoteFile(source);
	ForgetRemoteFile(target);
}

void DatabaseFileSystem::CopyFile(const string &source, const string &target, optional_ptr<FileOpener> opener) {
	OpenerFileSystem::CopyFile(source, target, opener);
	ForgetRemoteFile(target);
}

void DatabaseFileSystem::RemoveFile(const string &filename, optional_ptr<FileOpener> opener) {
	OpenerFileSystem::RemoveFile(filename, opener);
	ForgetRemoteFile(filename);
}

bool DatabaseFileSystem::TryRemoveFile(const string &filename, optional_ptr<FileOpener> opener) {
	if (!OpenerFileSystem::TryRemoveFile(filename, opener)) {
		return false;
	}
	ForgetRemoteFile(filename);
	return true;
}

void DatabaseFileSystem::RemoveFiles(const vector<string> &filenames, optional_ptr<FileOpener> opener) {
	// a removal that fails part way has removed some of the files: their cached blocks go either way
	absl::Cleanup forget = [&] {
		for (const auto &filename : filenames) {
			ForgetRemoteFile(filename);
		}
	};
	OpenerFileSystem::RemoveFiles(filenames, opener);
}

bool DatabaseFileSystem::RemoveDirectoryExtended(const string &directory, const RemoveDirectoryOptions &options,
                                                 optional_ptr<FileOpener> opener) {
	const auto removed = OpenerFileSystem::RemoveDirectoryExtended(directory, options, opener);
	if (IsRemote(directory)) {
		ExternalFileCache::Get(db).ForgetDirectory(directory);
	}
	return removed;
}

static FileSystem &ResolveLocalFileSystem(DatabaseInstance &db, unique_ptr<FileSystem> &owned) {
	auto &vfs = static_cast<VirtualFileSystem &>(*db.config.file_system);
	auto &default_fs = vfs.GetDefaultFileSystem();
	if (default_fs.IsLocalFileSystem()) {
		return default_fs;
	}
	owned = make_uniq<LocalFileSystem>();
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

ResultSetManager &DatabaseInstance::GetResultSetManager() {
	return *result_set_manager;
}

void DatabaseInstance::PublishSecurity(shared_ptr<const SecuritySnapshot> snapshot, idx_t catalog_version) {
	lock_guard<mutex> guard(security_lock);
	if (security && catalog_version <= security_version) {
		return;
	}
	security_version = catalog_version;
	current_security.store(snapshot.get(), std::memory_order_release);
	security = std::move(snapshot);
}

bool DatabaseInstance::SecurityCurrent(idx_t catalog_version) const {
	lock_guard<mutex> guard(security_lock);
	return security && security_version >= catalog_version;
}

shared_ptr<const SecuritySnapshot> DatabaseInstance::GetSecurity() const {
	lock_guard<mutex> guard(security_lock);
	return security;
}

ConnectionManager &DatabaseInstance::GetConnectionManager() {
	return *connection_manager;
}

ExtensionManager &DatabaseInstance::GetExtensionManager() {
	return *extension_manager;
}

FileSystem &DuckDB::GetFileSystem() {
	return instance->GetFileSystem();
}

Allocator &Allocator::Get(ClientContext &context) {
	return Allocator::Get(*context.db);
}

Allocator &Allocator::Get(DatabaseInstance &db) {
	return *db.config.allocator;
}

Allocator &Allocator::Get(AttachedDatabase &db) {
	return Allocator::Get(db.GetDatabase());
}

void DatabaseInstance::Configure(DBConfig &new_config, const char *database_path) {
	config.options = new_config.options;
	config.user_settings = new_config.user_settings;
	// carry over a capability set handed to us, so a database created by code with its own copy of
	// DuckDB can be given the extensions the binary that created it links
	config.linked_extensions = new_config.linked_extensions;

	if (Settings::Get<DuckDBAPISetting>(*this).empty()) {
		config.SetOptionByName("duckdb_api", "cpp");
	}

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
		config.file_system = make_uniq<VirtualFileSystem>(FileSystem::CreateLocal());
		auto memory_fs = make_uniq<MemoryFileSystem>(*this);
		memory_file_system = memory_fs.get();
		config.file_system->RegisterSubSystem(std::move(memory_fs));
	}
	config.http_transport_manager->Initialize(config);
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
		config.allocator = make_uniq<Allocator>();
	}
	config.block_allocator = std::move(new_config.block_allocator);
	if (!config.block_allocator) {
		auto default_block_size = Settings::Get<DefaultBlockSizeSetting>(config);
		config.block_allocator = make_uniq<BlockAllocator>(
		    *config.allocator, default_block_size, DBConfig::GetSystemAvailableMemory(*config.file_system) * 8 / 10,
		    config.options.block_allocator_size);
	}
	config.replacement_scans = std::move(new_config.replacement_scans);
	config.hidden_settings = std::move(new_config.hidden_settings);
	config.credential_settings = std::move(new_config.credential_settings);
	if (new_config.callback_manager) {
		config.callback_manager = std::move(new_config.callback_manager);
		new_config.callback_manager = make_uniq<ExtensionCallbackManager>();
	}
	// This is used to open e.g. parquet files. See DBPathAndType::CheckMagicBytes
	config.callback_manager->Register("__open_file__", OpenFileStorageExtension::Create());

	config.error_manager = std::move(new_config.error_manager);
	if (!config.error_manager) {
		config.error_manager = make_uniq<ErrorManager>();
	}
	if (!config.default_allocator) {
		config.default_allocator = Allocator::DefaultAllocatorReference();
	}
	if (new_config.buffer_pool) {
		config.buffer_pool = std::move(new_config.buffer_pool);
	} else {
		config.buffer_pool = make_shared_ptr<BufferPool>(*config.block_allocator, config.options.maximum_memory,
		                                                 config.options.allocator_bulk_deallocation_flush_threshold,
		                                                 config.options.external_file_cache_min_memory);
	}
	config.db_cache_entry = std::move(new_config.db_cache_entry);
	config.path_manager = std::move(new_config.path_manager);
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

idx_t DatabaseInstance::NumberOfThreads() {
	return scheduler->NumberOfThreads();
}

idx_t DuckDB::NumberOfThreads() {
	return instance->NumberOfThreads();
}

bool DatabaseInstance::ExtensionIsLoaded(const string &name) {
	return extension_manager->ExtensionIsLoaded(name);
}

bool DuckDB::ExtensionIsLoaded(const std::string &name) {
	return instance->ExtensionIsLoaded(name);
}

SettingLookupResult DatabaseInstance::TryGetCurrentSetting(const Identifier &key, Value &result) const {
	// check the session values
	auto &db_config = DBConfig::GetConfig(*this);
	return db_config.TryGetCurrentSetting(key, result);
}

shared_ptr<EncryptionUtil> DatabaseInstance::GetMbedTLSUtil(bool force_mbedtls) const {
	auto encryption_util = make_shared_ptr<duckdb_mbedtls::MbedTlsWrapper::AESStateMBEDTLSFactory>();

	if (force_mbedtls) {
		encryption_util->ForceMbedTLSUnsafe();
	}

	return encryption_util;
}

shared_ptr<EncryptionUtil> DatabaseInstance::GetEncryptionUtil(bool read_only) {
	auto force_mbedtls = config.options.force_mbedtls;

	if (force_mbedtls) {
		// return mbedtls if setting is enabled
		return GetMbedTLSUtil(force_mbedtls);
	}

	if (!config.encryption_util) {
		// No encryption_util, attempt to get a hold of httpfs
		if (read_only) {
			// load is attempted, but no install is performed
			ExtensionHelper::TryAutoLoadAvailableExtension(*this, "httpfs");
		} else {
			// load is attempted, otherwise install+load
			ExtensionHelper::TryAutoLoadExtension(*this, "httpfs");
		}
	}

	if (config.encryption_util) {
		// already available (potentially via httpfs loading)
		return config.encryption_util;
	}

	if (read_only) {
		// return mbedtls if database is read only
		// and OpenSSL not set
		return GetMbedTLSUtil(force_mbedtls);
	}

	throw InvalidConfigurationException("SereneDB currently has a read-only crypto module loaded. To write an "
	                                    "encrypted database or parquet file that is NOT securely encrypted, one can "
	                                    "use SET force_mbedtls_unsafe = 'true'.");
}

ValidChecker &DatabaseInstance::GetValidChecker() {
	return db_validity;
}

const duckdb_ext_api_v1 DatabaseInstance::GetExtensionAPIV1() {
	D_ASSERT(create_api_v1);
	return create_api_v1();
}

void DatabaseInstance::InvokeExtensionEntrypointV2(const ExtensionInitResult &init_result, const string &extension_name,
                                                   ext_init_c_api_v2_fun_t init_fun,
                                                   optional_ptr<ClientContext> context, bool statically_linked) {
	D_ASSERT(invoke_capi_v2);
	invoke_capi_v2(*this, init_result, extension_name, init_fun, context, statically_linked);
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
