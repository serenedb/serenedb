//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/log_storage.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/atomic.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/optional_idx.hpp"
#include <memory>
#include "iresearch/common/types.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/common/typedefs.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {

// Note: `LOG_` prefix is to avoid problems with DEBUG and ERROR macros, these are ToString-ed without the prefix
enum class LogLevel : uint8_t {
	LOG_TRACE = 10,
	LOG_DEBUG = 20,
	LOG_INFO = 30,
	LOG_WARNING = 40,
	LOG_ERROR = 50,
	LOG_FATAL = 60
};

enum class LogContextScope : uint8_t { DATABASE = 10, CONNECTION = 20, THREAD = 30 };

enum class LogMode : uint8_t { LEVEL_ONLY = 0, DISABLE_SELECTED = 1, ENABLE_SELECTED = 2 };

struct LogConfig {
	constexpr static const char *IN_MEMORY_STORAGE_NAME = "memory";
	constexpr static const char *STDOUT_STORAGE_NAME = "stdout";
	constexpr static const char *FILE_STORAGE_NAME = "file";

	constexpr static LogLevel DEFAULT_LOG_LEVEL = LogLevel::LOG_INFO;
	constexpr static const char *DEFAULT_LOG_STORAGE = IN_MEMORY_STORAGE_NAME;

	LogConfig();

	bool enabled;
	LogMode mode;
	LogLevel level;
	std::string storage;

	irs::containers::NodeHashSet<std::string> enabled_log_types;
	irs::containers::NodeHashSet<std::string> disabled_log_types;

protected:
	LogConfig(bool enabled, LogLevel level, LogMode mode, optional_ptr<irs::containers::NodeHashSet<std::string>> enabled_log_types,
	          optional_ptr<irs::containers::NodeHashSet<std::string>> disable_loggers);
};

struct LoggingContext {
	explicit LoggingContext(LogContextScope scope_p) : scope(scope_p) {
	}

	LogContextScope scope;

	optional_idx thread_id;
	optional_idx connection_id;
	optional_idx transaction_id;
	optional_idx query_id;
};

struct RegisteredLoggingContext {
	idx_t context_id;
	LoggingContext context;
};

struct CachedLogConfig {
	idx_t version = 0;
	std::shared_ptr<const LogConfig> config;
};

} // namespace duckdb

namespace magic_enum {

template <>
constexpr customize::customize_t customize::enum_name<duckdb::LogLevel>(duckdb::LogLevel value) noexcept {
	switch (value) {
	case duckdb::LogLevel::LOG_TRACE:
		return "TRACE";
	case duckdb::LogLevel::LOG_DEBUG:
		return "DEBUG";
	case duckdb::LogLevel::LOG_INFO:
		return "INFO";
	case duckdb::LogLevel::LOG_WARNING:
		return "WARNING";
	case duckdb::LogLevel::LOG_ERROR:
		return "ERROR";
	case duckdb::LogLevel::LOG_FATAL:
		return "FATAL";
	}
	return default_tag;
}

} // namespace magic_enum
