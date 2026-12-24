#include "iresearch/logging/log_type.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/log_storage.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/common/local_file_system.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

std::shared_ptr<Logger> LogManager::CreateLogger(LoggingContext context, bool thread_safe, bool mutable_settings) {
	if (mutable_settings) {
		return std::make_shared<MutableLogger>(config, RegisterLoggingContextInternal(context), *this);
	}
	if (!any_logging_enabled.load(std::memory_order_relaxed)) {
		return SharedNopLogger();
	}
	if (!thread_safe) {
		// TODO: implement ThreadLocalLogger and return it here
	}
	CachedLogConfig cache;
	return CreateLogger(context, cache);
}

std::shared_ptr<Logger> LogManager::CreateLogger(LoggingContext context, CachedLogConfig &cache) {
	if (cache.version != config_version.load(std::memory_order_acquire)) {
		absl::MutexLock lck(lock);
		cache.version = config_version.load(std::memory_order_relaxed);
		cache.config = std::make_shared<const LogConfig>(config);
	}
	return CreateLogger(context, cache.config);
}

std::shared_ptr<Logger> LogManager::CreateLogger(LoggingContext context, std::shared_ptr<const LogConfig> snapshot) {
	if (!snapshot->enabled) {
		return SharedNopLogger();
	}
	return std::make_shared<ThreadSafeLogger>(std::move(snapshot), context, *this);
}

std::shared_ptr<Logger> LogManager::SharedNopLogger() {
	return std::shared_ptr<Logger>(std::shared_ptr<Logger>(), &nop_logger);
}

RegisteredLoggingContext LogManager::RegisterLoggingContext(LoggingContext &context) {
	return RegisterLoggingContextInternal(context);
}

Logger &LogManager::GlobalLogger() {
	return *global_logger;
}

std::shared_ptr<Logger> LogManager::GlobalLoggerReference() {
	return global_logger;
}

void LogManager::Flush() {
	// Hot path: ClientContext::Begin/EndQueryInternal flush per query. When nothing has
	// been logged since the last flush, skip the lock + storage flush entirely.
	if (!has_buffered_entries.load(std::memory_order_relaxed) ||
	    !has_buffered_entries.exchange(false, std::memory_order_relaxed)) {
		return;
	}
	absl::MutexLock lck(lock);
	log_storage->FlushAll();
}

std::shared_ptr<LogStorage> LogManager::GetLogStorage() {
	absl::MutexLock lck(lock);
	return log_storage;
}

bool LogManager::CanScan(LoggingTargetTable table) {
	absl::MutexLock lck(lock);
	return log_storage->CanScan(table);
}

LogManager::LogManager(DatabaseInstance &db, LogConfig config_p)
    : config(std::move(config_p)), nop_logger(*this), db_instance(db) {
	PublishConfigInternal();
	any_logging_enabled.store(config.enabled, std::memory_order_relaxed);
	log_storage = std::make_unique<InMemoryLogStorage>(db);
}

LogManager::~LogManager() {
}

void LogManager::Initialize() {
	LoggingContext context(LogContextScope::DATABASE);
	global_logger = CreateLogger(context, true, true);

	RegisterDefaultLogTypes();
}

LogManager &LogManager::Get(ClientContext &context) {
	return context.db->GetLogManager();
}

RegisteredLoggingContext LogManager::RegisterLoggingContextInternal(LoggingContext &context) {
	auto id = next_registered_logging_context_index.fetch_add(1, std::memory_order_relaxed);
	if (id == NumericLimits<idx_t>::Maximum()) {
		throw InternalException("Ran out of available log context ids.");
	}
	return {id, context};
}

void LogManager::WriteLogEntry(timestamp_t timestamp, std::string_view log_type, LogLevel log_level,
                               std::string_view log_message, const RegisteredLoggingContext &context) {
	if (log_level == LogLevel::LOG_WARNING && context.context.scope != LogContextScope::DATABASE &&
	    Settings::Get<WarningsAsErrorsSetting>(db_instance)) {
		throw InvalidInputException(log_message);
	} else {
		absl::MutexLock lck(lock);
		log_storage->WriteLogEntry(timestamp, log_level, log_type, log_message, context);
		has_buffered_entries.store(true, std::memory_order_relaxed);
	}
}

void LogManager::SetConfig(DatabaseInstance &db, const LogConfig &config_p) {
	absl::MutexLock lck(lock);

	// We need extra handling for switching storage
	SetLogStorageInternal(db, config_p.storage);

	SetConfigInternal(config_p);
}

void LogManager::SetEnableLogging(bool enable) {
	absl::MutexLock lck(lock);
	config.enabled = enable;
	PublishConfigInternal();
	any_logging_enabled.store(enable, std::memory_order_relaxed);
}

void LogManager::SetLogMode(LogMode mode) {
	absl::MutexLock lck(lock);
	config.mode = mode;
	PublishConfigInternal();
}

void LogManager::SetLogLevel(LogLevel level) {
	absl::MutexLock lck(lock);
	config.level = level;
	PublishConfigInternal();
}

void LogManager::SetEnabledLogTypes(optional_ptr<irs::containers::NodeHashSet<std::string>> enabled_log_types) {
	absl::MutexLock lck(lock);
	if (enabled_log_types) {
		config.enabled_log_types = *enabled_log_types;
	} else {
		config.enabled_log_types = {};
	}
	PublishConfigInternal();
}

void LogManager::SetDisabledLogTypes(optional_ptr<irs::containers::NodeHashSet<std::string>> disabled_log_types) {
	absl::MutexLock lck(lock);
	if (disabled_log_types) {
		config.disabled_log_types = *disabled_log_types;
	} else {
		config.disabled_log_types = {};
	}
	PublishConfigInternal();
}

void LogManager::SetLogStorage(DatabaseInstance &db, const std::string &storage_name) {
	absl::MutexLock lck(lock);
	// 'SET logging_storage' cannot supply the path that file storage requires, so reject the switch
	// here (active storage preserved) and point users at enable_logging instead of installing a
	// path-less storage that throws on every later flush.
	auto storage_name_to_lower = absl::AsciiStrToLower(storage_name);
	if (storage_name_to_lower == LogConfig::FILE_STORAGE_NAME && config.storage != storage_name_to_lower) {
		throw InvalidConfigurationException(
		    "Cannot select 'file' log storage via 'SET logging_storage' because it requires a path. "
		    "Use CALL enable_logging(storage='file', storage_path='...') instead.");
	}
	SetLogStorageInternal(db, storage_name);
}

void LogManager::SetLogStorage(DatabaseInstance &db, const std::string &storage_name, std::shared_ptr<LogStorage> storage) {
	absl::MutexLock lck(lock);
	custom_storage_name = absl::AsciiStrToLower(storage_name);
	custom_storage = std::move(storage);
	SetLogStorageInternal(db, storage_name);
}

std::shared_ptr<LogStorage> LogManager::CreateLogStorageInternal(DatabaseInstance &db, const std::string &storage_name) {
	auto storage_name_to_lower = absl::AsciiStrToLower(storage_name);

	if (storage_name_to_lower == LogConfig::FILE_STORAGE_NAME) {
		auto &fs = FileSystem::GetFileSystem(db);
		if (fs.SubSystemIsDisabled(LocalFileSystem().GetName())) {
			throw InvalidConfigurationException("Can not enable file logging with the LocalFileSystem disabled");
		}
	}

	if (storage_name_to_lower == LogConfig::IN_MEMORY_STORAGE_NAME) {
		return std::make_shared<InMemoryLogStorage>(db);
	}
	if (storage_name_to_lower == LogConfig::STDOUT_STORAGE_NAME) {
		return std::make_shared<StdOutLogStorage>(db);
	}
	if (storage_name_to_lower == LogConfig::FILE_STORAGE_NAME) {
		return std::make_shared<FileLogStorage>(db);
	}
	if (!custom_storage || storage_name_to_lower != custom_storage_name) {
		throw InvalidInputException("Log storage '%s' is not yet registered", storage_name);
	}
	return custom_storage;
}

void LogManager::SetLogStorageInternal(DatabaseInstance &db, const std::string &storage_name) {
	auto storage_name_to_lower = absl::AsciiStrToLower(storage_name);

	if (config.storage == storage_name_to_lower) {
		return;
	}

	auto storage = CreateLogStorageInternal(db, storage_name);
	// Flush the old storage, we are going to replace it.
	log_storage->FlushAll();
	log_storage = std::move(storage);
	config.storage = storage_name_to_lower;
}

void LogManager::UpdateLogStorageConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config_value) {
	absl::MutexLock lck(lock);
	log_storage->UpdateConfig(db, config_value);
}

void LogManager::EnableLogging(DatabaseInstance &db, LogConfig new_config, const std::vector<std::string> &log_types,
                               case_insensitive_map_t<Value> &storage_config) {
	absl::MutexLock lck(lock);

	if (log_types.empty()) {
		new_config.mode = LogMode::LEVEL_ONLY;
	} else {
		new_config.enabled_log_types.clear();
		LogLevel min_log_level = LogLevel::LOG_FATAL;
		for (const auto &log_type : log_types) {
			auto lookup = LookupLogTypeInternal(log_type);
			if (!lookup) {
				throw InvalidInputException("Unknown log type: '%s'", log_type);
			}
			new_config.enabled_log_types.insert(lookup->name);
			min_log_level = std::min(min_log_level, lookup->level);
		}
		new_config.level = min_log_level;
		new_config.mode = LogMode::ENABLE_SELECTED;
	}
	new_config.enabled = true;

	auto storage = absl::AsciiStrToLower(new_config.storage) == config.storage
	                   ? log_storage
	                   : CreateLogStorageInternal(db, new_config.storage);
	if (!storage_config.empty()) {
		storage->UpdateConfig(db, storage_config);
	}
	if (storage != log_storage) {
		log_storage->FlushAll();
		log_storage = std::move(storage);
	}
	SetConfigInternal(std::move(new_config));
}

void LogManager::TruncateLogStorage() {
	absl::MutexLock lck(lock);
	log_storage->Truncate();
}

LogConfig LogManager::GetConfig() {
	absl::MutexLock lck(lock);
	return config;
}

optional_ptr<const LogType> LogManager::LookupLogType(const std::string &type) {
	absl::MutexLock lck(lock);
	return LookupLogTypeInternal(type);
}

optional_ptr<const LogType> LogManager::LookupLogTypeInternal(const std::string &type) {
	auto lookup = registered_log_types.find(type);
	if (lookup != registered_log_types.end()) {
		return *lookup->second;
	}
	return nullptr;
}

void LogManager::SetConfigInternal(LogConfig config_p) {
	// Apply the remainder of the config
	config = std::move(config_p);
	PublishConfigInternal();
	any_logging_enabled.store(config.enabled, std::memory_order_relaxed);
}

void LogManager::PublishConfigInternal() {
	config_version.fetch_add(1, std::memory_order_release);
	if (global_logger) {
		global_logger->UpdateConfig(config);
	}
}

void LogManager::RegisterLogType(std::unique_ptr<LogType> type) {
	absl::MutexLock lck(lock);

	auto lookup = registered_log_types.find(type->name);
	if (lookup != registered_log_types.end()) {
		throw InvalidInputException("Registered log writer '%s' already exists", type->name);
	}

	registered_log_types[type->name] = std::move(type);
}

void LogManager::RegisterDefaultLogTypes() {
	RegisterLogType(std::make_unique<DefaultLogType>());
	RegisterLogType(std::make_unique<FileSystemLogType>());
	RegisterLogType(std::make_unique<HTTPLogType>());
	RegisterLogType(std::make_unique<HTTPFSInfoLogType>());
	RegisterLogType(std::make_unique<QueryLogType>());
	RegisterLogType(std::make_unique<PhysicalOperatorLogType>());
	RegisterLogType(std::make_unique<MetricsLogType>());
	RegisterLogType(std::make_unique<AdaptiveFilterLogType>());
	RegisterLogType(std::make_unique<ParquetPrefetchLogType>());
	RegisterLogType(std::make_unique<AsyncTaskScheduleLogType>());
	RegisterLogType(std::make_unique<ExternalResourceLogType>());
	RegisterLogType(std::make_unique<ProgressVerificationLogType>());
}

} // namespace duckdb
