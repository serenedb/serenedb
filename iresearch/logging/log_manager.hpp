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
#include "iresearch/logging/log_type.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

#include <absl/synchronization/mutex.h>

namespace duckdb {
class LogManager;

// Thread-safe logger
class ThreadSafeLogger : public Logger {
public:
	explicit ThreadSafeLogger(std::shared_ptr<const LogConfig> config_p, LoggingContext &context_p, LogManager &manager);
	explicit ThreadSafeLogger(std::shared_ptr<const LogConfig> config_p, RegisteredLoggingContext context_p,
	                          LogManager &manager);

	// Main Logger API
	bool ShouldLog(std::string_view log_type, LogLevel log_level) override;
	void WriteLogInternal(std::string_view log_type, LogLevel log_level, std::string_view message) override;

	void Flush() override;
	bool IsThreadSafe() override {
		return true;
	}
	const LogConfig &GetConfig() const override {
		return *config;
	}

protected:
	LogManager &manager;
	const std::shared_ptr<const LogConfig> config;
	absl::Mutex lock;
	LoggingContext context;
	std::atomic<idx_t> context_id;
};

// Thread-safe Logger with mutable log settings
class MutableLogger : public Logger {
public:
	explicit MutableLogger(LogConfig &config_p, RegisteredLoggingContext context_p, LogManager &manager);

	// Main Logger API
	bool ShouldLog(std::string_view log_type, LogLevel log_level) override;
	void WriteLogInternal(std::string_view log_type, LogLevel log_level, std::string_view message) override;

	void Flush() override;
	bool IsThreadSafe() override {
		return true;
	}
	bool IsMutable() override {
		return true;
	}
	const LogConfig &GetConfig() const override {
		return config;
	}
	void UpdateConfig(LogConfig &new_config) override;

protected:
	LogManager &manager;
	// Atomics for lock-free log setting checks (enabled lives in the base as log_enabled)
	std::atomic<LogMode> mode;
	std::atomic<LogLevel> level;

	absl::Mutex lock;
	LogConfig config;
	const RegisteredLoggingContext context;
};

// For when logging is disabled: NOPs everything
class NopLogger : public Logger {
public:
	bool ShouldLog(std::string_view log_type, LogLevel log_level) override {
		return false;
	}
	void WriteLogInternal(std::string_view log_type, LogLevel log_level, std::string_view message) override {};
	void Flush() override {
	}
	bool IsThreadSafe() override {
		return true;
	}
	const LogConfig &GetConfig() const override {
		throw InternalException("Called GetConfig on NopLogger");
	}
};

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

	//! The global logger can be used when
	DUCKDB_API Logger &GlobalLogger();
	DUCKDB_API std::shared_ptr<Logger> GlobalLoggerReference();
	//! The global logger when it takes messages of [log_type] at [level], null otherwise
	std::shared_ptr<Logger> GlobalLoggerFor(std::string_view log_type, LogLevel level);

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
	DUCKDB_API void SetLogStorage(DatabaseInstance &db, const std::string &storage_name, std::shared_ptr<LogStorage> storage);

	DUCKDB_API void UpdateLogStorageConfig(DatabaseInstance &db, case_insensitive_map_t<Value> &config_value);

	DUCKDB_API void SetEnableStructuredLoggers(std::vector<std::string> &enabled_logger_types);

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

	std::string custom_storage_name;
	std::shared_ptr<LogStorage> custom_storage;
	case_insensitive_map_t<std::unique_ptr<LogType>> registered_log_types;
};

} // namespace duckdb
