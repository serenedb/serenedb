//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/log_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/logging/logger.hpp"
#include "iresearch/logging/log_storage.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {
class LogType;

// Holds global logging state
// - Handles configuration changes
// - Creates Loggers with cached configuration
// - Main sink for logs (either by logging directly into this, or by syncing a pre-cached set of log entries)
// - Holds the log storage
class LogManager {
	friend class ThreadSafeLogger;
	friend class MutableLogger;

public:
	// Note: two step initialization because Logger needs shared pointer to log manager TODO: can we clean up?
	explicit LogManager(DatabaseInstance &db, LogConfig config = LogConfig());
	~LogManager();
	void Initialize();

	DUCKDB_API static LogManager &Get(ClientContext &context);
	std::shared_ptr<Logger> CreateLogger(LoggingContext context, bool thread_safe = true, bool mutable_settings = false);
	std::shared_ptr<Logger> CreateLogger(LoggingContext context, CachedLogConfig &cache);
	std::shared_ptr<Logger> CreateLogger(LoggingContext context, std::shared_ptr<const LogConfig> snapshot);

	RegisteredLoggingContext RegisterLoggingContext(LoggingContext &context);

	DUCKDB_API bool RegisterLogStorage(const std::string &name, std::shared_ptr<LogStorage> &storage);

	//! The global logger can be used when
	DUCKDB_API Logger &GlobalLogger();
	DUCKDB_API std::shared_ptr<Logger> GlobalLoggerReference();

	//! Flush everything
	DUCKDB_API void Flush();

	//! Get a shared_ptr to the log storage (For example, to scan it)
	DUCKDB_API std::shared_ptr<LogStorage> GetLogStorage();
	DUCKDB_API bool CanScan(LoggingTargetTable table);

	DUCKDB_API void SetConfig(DatabaseInstance &db, const LogConfig &config);
	DUCKDB_API void SetEnableLogging(bool enable);
	DUCKDB_API void SetLogMode(LogMode mode);
	DUCKDB_API void SetLogLevel(LogLevel level);
	DUCKDB_API void SetEnabledLogTypes(optional_ptr<irs::containers::NodeHashSet<std::string>> enabled_log_types);
	DUCKDB_API void SetDisabledLogTypes(optional_ptr<irs::containers::NodeHashSet<std::string>> disabled_log_types);
	DUCKDB_API void SetLogStorage(DatabaseInstance &db, const std::string &storage_name);

	DUCKDB_API void UpdateLogStorageConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config_value);

	DUCKDB_API void EnableLogging(DatabaseInstance &db, LogConfig config, const std::vector<std::string> &log_types,
	                              case_insensitive_map_t<Value> &storage_config);

	DUCKDB_API void TruncateLogStorage();

	DUCKDB_API LogConfig GetConfig();

	DUCKDB_API void RegisterLogType(std::unique_ptr<LogType> type);
	DUCKDB_API optional_ptr<const LogType> LookupLogType(const std::string &type);
	DUCKDB_API void RegisterDefaultLogTypes();

protected:
	RegisteredLoggingContext RegisterLoggingContextInternal(LoggingContext &context);

	// This is to be called by the Loggers only, it does not verify log_level and log_type
	void WriteLogEntry(timestamp_t, std::string_view log_type, LogLevel log_level, std::string_view log_message,
	                   const RegisteredLoggingContext &context);

	std::shared_ptr<LogStorage> CreateLogStorageInternal(DatabaseInstance &db, const std::string &storage_name);
	void SetLogStorageInternal(DatabaseInstance &db, const std::string &storage_name);

	optional_ptr<const LogType> LookupLogTypeInternal(const std::string &type);

	void SetConfigInternal(LogConfig config);

	void PublishConfigInternal();
	std::shared_ptr<Logger> SharedNopLogger();

protected:
	absl::Mutex lock;
	LogConfig config;
	std::atomic<idx_t> config_version {0};
	std::atomic<bool> any_logging_enabled = false;
	// Set when an entry is buffered, cleared by Flush -- lets the per-query Flush skip the
	// lock + storage flush when nothing was logged since the last flush.
	std::atomic<bool> has_buffered_entries = false;

	std::shared_ptr<Logger> global_logger;
	NopLogger nop_logger;
	std::shared_ptr<LogStorage> log_storage;
	DatabaseInstance &db_instance;

	std::atomic<idx_t> next_registered_logging_context_index = 0;

	// Any additional LogStorages registered (by extensions for example)
	case_insensitive_map_t<std::shared_ptr<LogStorage>> registered_log_storages;
	case_insensitive_map_t<std::unique_ptr<LogType>> registered_log_types;
};

} // namespace duckdb
