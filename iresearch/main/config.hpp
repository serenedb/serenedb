//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/config.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/storage/storage_info.hpp"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/cgroups.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/access_mode.hpp"
#include "iresearch/common/enums/cache_validation_mode.hpp"
#include "iresearch/common/enums/thread_pin_mode.hpp"
#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/common/enums/optimizer_type.hpp"
#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/common/file_system.hpp"
#include <set>
#include "iresearch/common/types/value.hpp"
#include <vector>
#include "iresearch/common/winapi.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/function/replacement_scan.hpp"
#include "iresearch/function/encoding_function.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/execution/index/index_type_set.hpp"
#include "iresearch/logging/logging.hpp"
#include "iresearch/main/user_settings.hpp"
#include "iresearch/common/types/type_manager.hpp"
#include "iresearch/common/storage_compatibility.hpp"
#include "iresearch/common/enums/debug_verification_mode.hpp"
#include "iresearch/common/enums/debug_order_verification.hpp"

namespace duckdb {
class ArrowTypeExtension;
struct ArrowExtensionMetadata;
struct ArrowTypeExtensionSet;

class BlockAllocator;
class BufferManager;
class BufferPool;
class CastFunctionSet;
class CollationBinding;
class ClientContext;
class DuckDB;

class ErrorManager;
class TableFunctionRef;
class OperatorExtension;
class StorageExtension;
class ExtensionCallback;
class SecretManager;
class EncryptionUtil;
class HTTPTransportManager;
class HTTPUtil;
class ExtensionCallbackManager;
class TypeManager;
class AttachedDatabase;
class Catalog;
class DatabaseInstance;
class SecretStorage;
class TransactionManager;

struct DBConfig;
struct SettingLookupResult;

struct InternalCatalog {
	std::unique_ptr<Catalog> catalog;
	std::unique_ptr<TransactionManager> transaction_manager;
};

typedef std::function<InternalCatalog(AttachedDatabase &db)> create_internal_catalog_t;

typedef std::shared_ptr<ClientContext> (*create_client_context_t)(DatabaseInstance &db);

typedef std::unique_ptr<SecretStorage> (*create_secret_storage_t)(DatabaseInstance &db, const std::string &name, bool persistent);
typedef LogicalType (*copy_to_written_type_t)(const LogicalType &type);
class ValueDecoder;
typedef std::unique_ptr<ValueDecoder> (*create_postgres_decoder_t)(ClientContext &context, const LogicalType &type);

//! NOTE: DBConfigOptions is mostly deprecated.
//! If you want to add a setting that can be set by the user, add it as a generic setting to `settings.json`.
//! See e.g. "http_proxy" (HTTPProxySetting) as an example
struct DBConfigOptions {
	//! Database file path. May be empty for in-memory mode
	std::string database_path;
	//! Database type. If empty, automatically extracted from `database_path`, where a `type:path` syntax is expected
	std::string database_type;
	//! Access mode of the database (AUTOMATIC, READ_ONLY or READ_WRITE)
	AccessMode access_mode = AccessMode::AUTOMATIC;
	//! The maximum memory used by the database system (in bytes). Default: 80% of System available memory
	idx_t maximum_memory = DConstants::INVALID_INDEX;
	//! The maximum size of the 'temp_directory' folder when set (in bytes). Default: 90% of available disk space.
	idx_t maximum_swap_space = DConstants::INVALID_INDEX;
	//! The disk space copies of evicted external file cache blocks may take (in bytes). Default: half of the swap
	//! space.
	idx_t external_file_cache_spill_size = DConstants::INVALID_INDEX;
	idx_t external_file_cache_min_memory = DConstants::INVALID_INDEX;
	//! The maximum amount of CPU threads used by the database system. Default: all available.
	idx_t maximum_threads = DConstants::INVALID_INDEX;
	//! HTTP client limit derived from thread counts unless configured
	idx_t http_client_pool_capacity = DConstants::INVALID_INDEX;
	//! Whether or not to create and use a temporary directory to store intermediates that do not fit in memory
	bool use_temporary_directory = true;
	//! Directory to store temporary structures that do not fit in memory
	std::string temporary_directory;
	StorageCompatibility storage_compatibility = StorageCompatibility::SereneDBLatest();
	//! Initialize the database with the standard set of DuckDB functions
	//! You should probably not touch this unless you know what you are doing
	bool initialize_default_database = true;
	std::string system_object_prefix = "duckdb_";
	std::string product_name = "DuckDB";
	std::string product_version;
	std::string product_source_id;
	//! Enable mbedtls explicitly (overrides OpenSSL if available)
	bool force_mbedtls = false;
	//! Attached database names compare case-sensitively
	bool case_sensitive_database_names = false;
	//! The set of disabled optimizers (default empty)
	std::set<OptimizerType> disabled_optimizers;
	//! Force a specific schema for VARIANT shredding
	LogicalType force_variant_shredding = LogicalType::INVALID;
	//! Database configuration variable default values;
	case_insensitive_map_t<Value> set_variable_defaults;
	//! Debug setting - how to initialize  blocks in the storage layer when allocating
	DebugInitialize debug_initialize = DebugInitialize::NO_INITIALIZE;
	//! Debug setting - how to verify ORDER BY results (e.g. by rewriting ORDER BY into create_sort_key)
	DebugOrderVerification debug_order_verification = DebugOrderVerification::NONE;
	//! The set of user-provided options
	identifier_map_t<Value> user_options;
	//! The set of unrecognized (other) options
	identifier_map_t<Value> unrecognized_options;
	//! If bulk deallocation larger than this occurs, flush outstanding allocations (1 << 30, ~1GB)
	idx_t allocator_bulk_deallocation_flush_threshold = 536870912ULL;
	//! Delta Only! - Fall back to recognizing Variant columns structurally
	bool variant_legacy_encoding = false;
	//! Metadata from DuckDB callers
	std::string custom_user_agent;
	//! HTTP proxy host (defaults to the HTTP_PROXY environment variable when unset)
	std::string http_proxy;
	//! Paths that are explicitly allowed, even if enable_external_access is false
	irs::containers::NodeHashSet<std::string> allowed_paths;
	//! Directories that are explicitly allowed, even if enable_external_access is false
	std::set<std::string> allowed_directories;
	//! Additional configuration options that are allowed to be changed even when the configuration is locked
	identifier_set_t allowed_configs;
	//! The log configuration
	LogConfig log_config = LogConfig();
	//! Physical memory that the block allocator is allowed to use (this memory is never freed and cannot be reduced)
	idx_t block_allocator_size = 0;
	//! Whether to print bindings when printing the plan (debug mode only)
	static bool debug_print_bindings; // NOLINT: debug setting
	//! The global verification mode
	static DebugVerificationMode global_verification_mode; // NOLINT: debug setting
};

struct DBConfig {
	friend class DatabaseInstance;

public:
	DUCKDB_API DBConfig();
	DUCKDB_API ~DBConfig();

	//! Replacement table scans are automatically attempted when a table name cannot be found in the schema
	std::vector<ReplacementScan> replacement_scans;

	//! The FileSystem to use, can be overwritten to allow for injecting custom file systems for testing purposes (e.g.
	//! RamFS or something similar)
	std::unique_ptr<FileSystem> file_system;
	//! Secret manager
	std::unique_ptr<SecretManager> secret_manager;
	//! The allocator used by the system
	std::unique_ptr<Allocator> allocator;
	//! The block allocator used by the system
	std::unique_ptr<BlockAllocator> block_allocator;
	//! Database configuration options
	DBConfigOptions options;
	//! Error manager
	std::unique_ptr<ErrorManager> error_manager;
	//! A reference to the (shared) default allocator (Allocator::DefaultAllocator)
	std::shared_ptr<Allocator> default_allocator;
	//! A buffer pool can be shared across multiple databases (if desired).
	std::shared_ptr<BufferPool> buffer_pool;
	//! Provide a custom buffer manager implementation (if desired).
	std::shared_ptr<BufferManager> buffer_manager;
	//! Encryption Util for OpenSSL and MbedTLS
	std::shared_ptr<EncryptionUtil> encryption_util;
	create_internal_catalog_t create_internal_catalog;
	create_client_context_t create_client_context = nullptr;
	create_secret_storage_t create_secret_storage = nullptr;
	copy_to_written_type_t copy_to_written_type = nullptr;
	create_postgres_decoder_t create_postgres_decoder = nullptr;
	//! Database configuration variables as controlled by SET
	GlobalUserSettings user_settings;
	identifier_set_t hidden_settings;
	identifier_set_t credential_settings;

public:
	DUCKDB_API static DBConfig &GetConfig(ClientContext &context);
	DUCKDB_API static DBConfig &GetConfig(DatabaseInstance &db);
	DUCKDB_API static const DBConfig &GetConfig(const ClientContext &context);
	DUCKDB_API static const DBConfig &GetConfig(const DatabaseInstance &db);
	DUCKDB_API static std::vector<ConfigurationOption> GetOptions();
	DUCKDB_API static std::vector<ConfigurationAlias> GetAliases();
	DUCKDB_API static idx_t GetOptionCount();
	DUCKDB_API static idx_t GetAliasCount();
	DUCKDB_API static std::vector<Identifier> GetOptionNames();
	DUCKDB_API static bool IsInMemoryDatabase(const char *database_path);
	DUCKDB_API std::string SystemObjectName(std::string_view name) const;

	DUCKDB_API void AddExtensionOption(const Identifier &name, std::string description, LogicalType parameter,
	                                   const Value &default_value = Value(), set_option_callback_t function = nullptr,
	                                   SetScope default_scope = SetScope::SESSION, bool is_debug = false,
	                                   bool is_deprecated = false);
	DUCKDB_API void AddExtensionOption(const Identifier &name, std::string description, LogicalType parameter,
	                                   const Value &default_value, set_option_callback_t function,
	                                   reset_option_callback_t reset_function,
	                                   SetScope default_scope = SetScope::SESSION, bool no_reset_all = false,
	                                   bool rebind = false, bool refuses_null = false,
	                                   SettingAccess access = {SettingContext::SUPERUSER, true, false});
	DUCKDB_API identifier_map_t<ExtensionOption> GetExtensionSettings() const;
	DUCKDB_API bool TryGetExtensionOption(const Identifier &name, ExtensionOption &result) const;
	//! Fetch an option by index. Returns a pointer to the option, or nullptr if out of range
	DUCKDB_API static optional_ptr<const ConfigurationOption> GetOptionByIndex(idx_t index);
	//! Fetcha n alias by index, or nullptr if out of range
	DUCKDB_API static optional_ptr<const ConfigurationAlias> GetAliasByIndex(idx_t index);
	//! Fetch an option by name. Returns a pointer to the option, or nullptr if none exists.
	DUCKDB_API static optional_ptr<const ConfigurationOption> GetOptionByName(const Identifier &name);
	DUCKDB_API void SetOption(const ConfigurationOption &option, const Value &value);
	DUCKDB_API void SetOption(optional_ptr<DatabaseInstance> db, const ConfigurationOption &option, const Value &value);
	DUCKDB_API void SetOption(const Identifier &name, Value value);
	DUCKDB_API void SetOption(idx_t setting_index, Value value);
	DUCKDB_API void SetOptionByName(const Identifier &name, const Value &value);
	DUCKDB_API void ResetOption(optional_ptr<DatabaseInstance> db, const ConfigurationOption &option);
	DUCKDB_API void ResetOption(const ExtensionOption &extension_option);
	DUCKDB_API void ResetGenericOption(idx_t setting_index);
	DUCKDB_API optional_idx TryGetSettingIndex(const Identifier &name,
	                                           optional_ptr<const ConfigurationOption> &option) const;
	static LogicalType ParseLogicalType(std::string_view type);

	DUCKDB_API void CheckLock(const Identifier &name);

	DUCKDB_API static idx_t ParseMemoryLimit(const std::string &arg);

	//! Sets the disabled compression methods
	DUCKDB_API void SetDisabledCompressionMethods(const std::vector<CompressionType> &disabled_compression_methods);
	//! Returns a list of disabled compression methods
	DUCKDB_API std::vector<CompressionType> GetDisabledCompressionMethods() const;

	//! Returns the encode function matching the encoding name.
	DUCKDB_API optional_ptr<EncodingFunction> GetEncodeFunction(const std::string &name) const;
	DUCKDB_API void RegisterEncodeFunction(const EncodingFunction &function) const;
	//! Returns the encode function names.
	DUCKDB_API std::vector<std::reference_wrapper<EncodingFunction>> GetLoadedEncodedFunctions() const;
	//! Returns the encode function matching the encoding name.
	DUCKDB_API ArrowTypeExtension GetArrowExtension(ArrowExtensionMetadata info) const;
	DUCKDB_API ArrowTypeExtension GetArrowExtension(const LogicalType &type) const;
	DUCKDB_API bool HasArrowExtension(const LogicalType &type) const;
	DUCKDB_API bool HasArrowExtension(ArrowExtensionMetadata info) const;
	DUCKDB_API void RegisterArrowExtension(const ArrowTypeExtension &extension) const;

	DUCKDB_API CastFunctionSet &GetCastFunctions();
	DUCKDB_API const CastFunctionSet &GetCastFunctions() const;
	DUCKDB_API TypeManager &GetTypeManager();
	DUCKDB_API CollationBinding &GetCollationBinding();
	DUCKDB_API IndexTypeSet &GetIndexTypes();
	static idx_t GetSystemMaxThreads(FileSystem &fs);
	static idx_t GetSystemMaxAsyncThreads(FileSystem &fs);
	static idx_t GetSystemAvailableMemory(FileSystem &fs);
	static optional_idx ParseMemoryLimitSlurm(const std::string &arg);
	void SetDefaultMaxMemory();
	void SetDefaultTempDirectory();

	OrderType ResolveOrder(ClientContext &context, OrderType order_type) const;
	OrderByNullType ResolveNullOrder(ClientContext &context, OrderType order_type, OrderByNullType null_type) const;
	std::string UserAgent() const;

	//! Returns the value of a setting currently. If the setting is not set by the user, returns the default value.
	SettingLookupResult TryGetCurrentSetting(const Identifier &key, Value &result) const;
	//! Returns the value of a setting set by the user currently
	SettingLookupResult TryGetCurrentUserSetting(idx_t setting_index, Value &result) const;
	//! Returns the default value of an option
	static SettingLookupResult TryGetDefaultValue(optional_ptr<const ConfigurationOption> option, Value &result);

	bool CanAccessFile(const std::string &path, FileType type);
	void AddAllowedConfig(const Identifier &config_name);
	void AddAllowedDirectory(const std::string &path);
	void AddAllowedPath(const std::string &path);
	//! Allows a database file and its WAL files, so a database can be opened while external access is disabled.
	//! Only possible through API calls, not SQL calls.
	void AddAllowedDatabasePath(const std::string &database_path);
	std::vector<std::string> GetAllowedDirectories() const;
	std::vector<std::string> GetAllowedPaths() const;
	std::string SanitizeAllowedPath(const std::string &path) const;
	ExtensionCallbackManager &GetCallbackManager();
	const ExtensionCallbackManager &GetCallbackManager() const;

	void SetHTTPUtil(const std::shared_ptr<HTTPUtil> &new_http_util);
	HTTPUtil &GetHTTPUtil() const;
	DUCKDB_API HTTPTransportManager &GetHTTPTransportManager();
	DUCKDB_API const HTTPTransportManager &GetHTTPTransportManager() const;

private:
	mutable absl::Mutex config_lock;
	//! Guards allowed_paths and allowed_directories, which a running instance can extend while files are being opened
	mutable absl::Mutex allowed_paths_lock;
	mutable absl::Mutex disabled_compression_lock;
	std::vector<CompressionType> disabled_compression_methods;
	std::unique_ptr<EncodingFunctionSet> encoding_functions;
	std::unique_ptr<ArrowTypeExtensionSet> arrow_extensions;
	std::unique_ptr<TypeManager> type_manager;
	std::unique_ptr<CollationBinding> collation_bindings;
	std::unique_ptr<IndexTypeSet> index_types;
	std::unique_ptr<ExtensionCallbackManager> callback_manager;
	bool is_user_config = true;
	//! HTTP provider publication and bounded client ownership
	std::unique_ptr<HTTPTransportManager> http_transport_manager;
};

} // namespace duckdb
