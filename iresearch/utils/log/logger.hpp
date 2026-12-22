//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/logger.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/log/logging.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/string/util.hpp"

#include <atomic>

namespace duckdb {
class ClientContext;
class DatabaseInstance;

//! Internal
#define DUCKDB_LOG_INTERNAL(SOURCE, TYPE, LEVEL, ...)                                                                  \
	{                                                                                                                  \
		auto &logger_ref_ = Logger::Get(SOURCE);                                                                       \
		if (logger_ref_.LogEnabled() && logger_ref_.ShouldLog(TYPE, LEVEL)) {                                          \
			logger_ref_.WriteLog(TYPE, LEVEL, __VA_ARGS__);                                                            \
		}                                                                                                              \
	}

//! Default Loggers
#define DUCKDB_LOG_TRACE(SOURCE, ...)                                                                                  \
	DUCKDB_LOG_INTERNAL(SOURCE, DefaultLogType::NAME, LogLevel::LOG_TRACE, __VA_ARGS__)
#define DUCKDB_LOG_DEBUG(SOURCE, ...)                                                                                  \
	DUCKDB_LOG_INTERNAL(SOURCE, DefaultLogType::NAME, LogLevel::LOG_DEBUG, __VA_ARGS__)
#define DUCKDB_LOG_INFO(SOURCE, ...) DUCKDB_LOG_INTERNAL(SOURCE, DefaultLogType::NAME, LogLevel::LOG_INFO, __VA_ARGS__)
#define DUCKDB_LOG_WARNING(SOURCE, ...)                                                                                \
	DUCKDB_LOG_INTERNAL(SOURCE, DefaultLogType::NAME, LogLevel::LOG_WARNING, __VA_ARGS__)
#define DUCKDB_LOG_ERROR(SOURCE, ...)                                                                                  \
	DUCKDB_LOG_INTERNAL(SOURCE, DefaultLogType::NAME, LogLevel::LOG_ERROR, __VA_ARGS__)
#define DUCKDB_LOG_FATAL(SOURCE, ...)                                                                                  \
	DUCKDB_LOG_INTERNAL(SOURCE, DefaultLogType::NAME, LogLevel::LOG_FATAL, __VA_ARGS__)

//! LogType based loggers
#define DUCKDB_LOG(SOURCE, LOG_TYPE_CLASS, ...)                                                                        \
	DUCKDB_LOG_INTERNAL(SOURCE, LOG_TYPE_CLASS::NAME, LOG_TYPE_CLASS::LEVEL,                                           \
	                    LOG_TYPE_CLASS::ConstructLogMessage(__VA_ARGS__))

//! Main logging interface
class Logger {
public:
	virtual ~Logger() = default;

	// Main Logging interface. In most cases the macros above should be used instead of calling these directly
	virtual bool ShouldLog(std::string_view log_type, LogLevel log_level) = 0;
	void WriteLog(std::string_view log_type, LogLevel log_level, std::string_view message) {
		WriteLogInternal(log_type, log_level, message);
	}

	// Inline gate so DUCKDB_LOG_INTERNAL skips the virtual ShouldLog dispatch when this logger is
	// disabled (the shared NopLogger used when logging is off, the common case).
	bool LogEnabled() const noexcept {
		return log_enabled.load(std::memory_order_relaxed);
	}

	// const char* disambiguates a no-extra-arg call from the format template below; string_view
	// covers std::string / string_view callers. (string_t callers pass a view explicitly.)
	void WriteLog(std::string_view log_type, LogLevel log_level, const char *message) {
		WriteLog(log_type, log_level, std::string_view(message));
	}

	// Syntactic sugar for formatted strings
	template <typename... ARGS>
	void WriteLog(std::string_view log_type, LogLevel log_level, const char *format_string, const ARGS &...params) {
		auto formatted_string = StringUtil::Format(format_string, params...);
		WriteLog(log_type, log_level, std::string_view(formatted_string));
	}

	virtual void Flush() = 0;

	DUCKDB_API static Logger &Get(const ClientContext &client_context);
	DUCKDB_API static Logger &Get(const DatabaseInstance &db);
	static Logger &Get(const std::shared_ptr<Logger> &logger) {
		return *logger;
	}

	template <class T>
	static void Flush(T &log_context_source) {
		Get(log_context_source).Flush();
	}

	virtual bool IsThreadSafe() = 0;
	virtual bool IsMutable() {
		return false;
	};
	virtual void UpdateConfig(LogConfig &new_config) {
		throw InternalException("Cannot update the config of this logger!");
	}
	virtual const LogConfig &GetConfig() const = 0;

protected:
	virtual void WriteLogInternal(std::string_view log_type, LogLevel log_level, std::string_view message) = 0;

protected:
	// Lock-free gate read by LogEnabled(). NopLogger leaves it false; enabled loggers set it true.
	std::atomic<bool> log_enabled = false;
};

} // namespace duckdb
