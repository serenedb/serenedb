//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/log_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/logging/logging.hpp"
#include "iresearch/common/string_util.hpp"

#include <span>
#include <string_view>
#include <utility>

namespace duckdb {

struct FileHandle;
struct BaseRequest;
struct HTTPResponse;
class PhysicalOperator;
enum class PhysicalOperatorType : uint8_t;
//! Log types provide some structure to the formats that the different log messages can have
//! For now, this holds a type that the VARCHAR value will be auto-cast into.
class LogType {
public:
	//! Construct an unstructured type
	LogType(std::string_view name_p, const LogLevel &level_p)
	    : name(name_p), level(level_p), is_structured(false), type(LogicalType::VARCHAR) {
	}
	//! Construct a structured type
	LogType(std::string_view name_p, const LogLevel &level_p, LogicalType structured_type)
	    : name(name_p), level(level_p), is_structured(true), type(std::move(structured_type)) {
		if (!type.IsNested()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("LogType must be nested if the type is explicitly set"));
		}
	}

	std::string name;
	LogLevel level;

	bool is_structured;
	LogicalType type;
};

class DefaultLogType : public LogType {
public:
	static constexpr const char *NAME = "";
	static constexpr LogLevel LEVEL = LogLevel::LOG_INFO;

	DefaultLogType() : LogType(NAME, LEVEL) {
	}
};

class QueryLogType : public LogType {
public:
	static constexpr const char *NAME = "QueryLog";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	QueryLogType() : LogType(NAME, LEVEL) {};

	static std::string ConstructLogMessage(std::string_view str);
};

class FileSystemLogType : public LogType {
public:
	static constexpr const char *NAME = "FileSystem";
	static constexpr LogLevel LEVEL = LogLevel::LOG_TRACE;

	//! Construct the log type
	FileSystemLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(const FileHandle &handle, std::string_view op, int64_t bytes, idx_t pos);
	static std::string ConstructLogMessage(const FileHandle &handle, std::string_view op);
};

class HTTPLogType : public LogType {
public:
	static constexpr const char *NAME = "HTTP";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	//! Construct the log types
	HTTPLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(BaseRequest &request, optional_ptr<HTTPResponse> response);

	// FIXME: HTTPLogType should be structured probably
	static std::string ConstructLogMessage(std::string_view str) {
		return std::string(str);
	}
};

class PhysicalOperatorLogType : public LogType {
public:
	static constexpr const char *NAME = "PhysicalOperator";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	//! Construct the log type
	PhysicalOperatorLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(const PhysicalOperator &op, std::string_view class_p, std::string_view event,
	                                  std::span<const std::pair<std::string_view, std::string_view>> info);
	static std::string ConstructLogMessage(PhysicalOperatorType operator_type,
	                                  const std::vector<std::pair<std::string, std::string>> &parameters, std::string_view class_p,
	                                  std::string_view event,
	                                  std::span<const std::pair<std::string_view, std::string_view>> info);
};

class MetricsLogType : public LogType {
public:
	static constexpr const char *NAME = "Metrics";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	//! Construct the log type
	MetricsLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(std::string_view metric, const Value &value);
};

class AdaptiveFilterLogType : public LogType {
public:
	static constexpr const char *NAME = "AdaptiveFilter";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	AdaptiveFilterLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(const char *event, std::string_view file_path, const std::vector<idx_t> &permutation,
	                                  const std::vector<std::pair<std::string, std::string>> &info);
};

class ParquetPrefetchLogType : public LogType {
public:
	static constexpr const char *NAME = "ParquetPrefetch";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	ParquetPrefetchLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(std::string_view file_path, idx_t row_group_id, bool fully_filtered,
	                                  const char *strategy, const std::vector<std::vector<std::string>> &prefetch_groups,
	                                  const std::vector<std::string> &minimal_filters, uint64_t accepted_column_gap);
};

class AsyncTaskScheduleLogType : public LogType {
public:
	static constexpr const char *NAME = "AsyncTaskSchedule";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	AsyncTaskScheduleLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(std::string_view pool, idx_t task_count);
};

class ProgressVerificationLogType : public LogType {
public:
	static constexpr const char *NAME = "ProgressVerification";
	static constexpr LogLevel LEVEL = LogLevel::LOG_INFO;

	ProgressVerificationLogType();

	static LogicalType GetLogType();

	static std::string ConstructLogMessage(std::string_view invariant, std::string_view operator_name,
	                                  std::string_view pipeline, std::string_view detail);
};

class ExternalResourceLogType : public LogType {
public:
	static constexpr const char *NAME = "ExternalResource";
	static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

	ExternalResourceLogType();

	static LogicalType GetLogType();

	//! One recipe callback invocation (create/status/destroy), logged on response. `error` is empty on
	//! success (rendered NULL); `resource_name` is empty for an anonymous resource (rendered NULL).
	static std::string ConstructLogMessage(std::string_view resource_type, std::string_view resource_name,
	                                  std::string_view operation, std::string_view error, const Value &extra_info);
};

} // namespace duckdb
