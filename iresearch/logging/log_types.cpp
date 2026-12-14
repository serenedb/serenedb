#include "iresearch/logging/log_type.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/file_opener.hpp"
#include "iresearch/main/http/http_util.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/logging/file_system_logger.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "utf8proc_wrapper.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

constexpr LogLevel DefaultLogType::LEVEL;
constexpr LogLevel FileSystemLogType::LEVEL;
constexpr LogLevel QueryLogType::LEVEL;
constexpr LogLevel HTTPLogType::LEVEL;
constexpr LogLevel PhysicalOperatorLogType::LEVEL;
constexpr LogLevel MetricsLogType::LEVEL;
constexpr LogLevel AdaptiveFilterLogType::LEVEL;
constexpr LogLevel ParquetPrefetchLogType::LEVEL;
constexpr LogLevel AsyncTaskScheduleLogType::LEVEL;
constexpr LogLevel ProgressVerificationLogType::LEVEL;

//===--------------------------------------------------------------------===//
// QueryLogType
//===--------------------------------------------------------------------===//
std::string QueryLogType::ConstructLogMessage(std::string_view str) {
	return std::string(str);
}

//===--------------------------------------------------------------------===//
// FileSystemLogType
//===--------------------------------------------------------------------===//
FileSystemLogType::FileSystemLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

// FIXME: Manual JSON strings are not winning any style points
std::string FileSystemLogType::ConstructLogMessage(const FileHandle &handle, std::string_view op, int64_t bytes, idx_t pos) {
	return absl::StrCat("{\"fs\":\"", handle.file_system.GetName(), "\",\"path\":\"", handle.path, "\",\"op\":\"", op,
	                    "\",\"bytes\":\"", bytes, "\",\"pos\":\"", pos, "\"}");
}
std::string FileSystemLogType::ConstructLogMessage(const FileHandle &handle, std::string_view op) {
	return absl::StrCat("{\"fs\":\"", handle.file_system.GetName(), "\",\"path\":\"", handle.path, "\",\"op\":\"", op,
	                    "\"}");
}

LogicalType FileSystemLogType::GetLogType() {
	LogicalType result;
	child_list_t<LogicalType> child_list = {
	    {"fs", LogicalType::VARCHAR},   {"path", LogicalType::VARCHAR}, {"op", LogicalType::VARCHAR},
	    {"bytes", LogicalType::BIGINT}, {"pos", LogicalType::BIGINT},
	};
	return LogicalType::STRUCT(child_list);
}

//===--------------------------------------------------------------------===//
// HTTPLogType
//===--------------------------------------------------------------------===//
HTTPLogType::HTTPLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType HTTPLogType::GetLogType() {
	child_list_t<LogicalType> request_child_list = {
	    {"type", LogicalType::VARCHAR},
	    {"url", LogicalType::VARCHAR},
	    {"start_time", LogicalType::TIMESTAMP_TZ},
	    {"duration_ms", LogicalType::BIGINT},
	    {"request_body_length", LogicalType::UBIGINT},
	    {"headers", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
	};
	auto request_type = LogicalType::STRUCT(request_child_list);

	child_list_t<LogicalType> response_child_list = {
	    {"status", LogicalType::VARCHAR},
	    {"reason", LogicalType::VARCHAR},
	    {"headers", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
	};
	auto response_type = LogicalType::STRUCT(response_child_list);

	LogicalType result_type;
	child_list_t<LogicalType> child_list = {{"request", request_type}, {"response", response_type}};
	return LogicalType::STRUCT(child_list);
}

static Value CreateHTTPHeadersValue(const HTTPHeaders &headers) {
	std::vector<Value> keys;
	std::vector<Value> values;
	for (const auto &header : headers) {
		keys.emplace_back(header.first);
		values.emplace_back(header.second);
	}
	return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, keys, values);
}

static Value HTTPStatusToLogValue(HTTPStatusCode status) {
	const auto name = magic_enum::enum_name(status);
	if (name.empty()) {
		return Value(absl::StrCat(static_cast<uint16_t>(status)));
	}
	return Value(name);
}

std::string HTTPLogType::ConstructLogMessage(BaseRequest &request, optional_ptr<HTTPResponse> response) {
	child_list_t<Value> request_child_list = {
	    {"type", Value(magic_enum::enum_name(request.type))},
	    {"url", Value(request.url)},
	    {"headers", CreateHTTPHeadersValue(request.headers)},
	    {"start_time", request.have_request_timing ? Value::TIMESTAMP(request.request_system_start) : Value()},
	    {"duration_ms",
	     request.have_request_timing
	         ? Value::BIGINT(TimePoint::ElapsedMillis(request.request_monotonic_start, request.request_monotonic_end))
	         : Value()},
	    {"request_body_length", request.request_body_length ? Value::UBIGINT(request.request_body_length) : Value()}};
	auto request_value = Value::STRUCT(request_child_list);
	Value response_value;
	if (response) {
		child_list_t<Value> response_child_list = {
		    {"status", HTTPStatusToLogValue(response->status)},
		    {"reason", Value(response->reason.empty() ? response->GetRequestError() : response->reason)},
		    {"headers", CreateHTTPHeadersValue(response->headers)},
		};
		response_value = Value::STRUCT(response_child_list);
	}

	child_list_t<Value> child_list = {{"request", request_value}, {"response", response_value}};

	return Value::STRUCT(child_list).ToString();
}

//===--------------------------------------------------------------------===//
// PhysicalOperatorLogType
//===--------------------------------------------------------------------===//
PhysicalOperatorLogType::PhysicalOperatorLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType PhysicalOperatorLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"operator_type", LogicalType::VARCHAR},
	    {"parameters", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
	    {"class", LogicalType::VARCHAR},
	    {"event", LogicalType::VARCHAR},
	    {"info", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
	};
	return LogicalType::STRUCT(child_list);
}

template <class ITERABLE>
static Value StringPairIterableToMap(const ITERABLE &iterable) {
	std::vector<Value> keys;
	std::vector<Value> values;
	for (const auto &kv : iterable) {
		keys.emplace_back(kv.first);
		values.emplace_back(kv.second);
	}
	return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(keys), std::move(values));
}

template <class PARAMETERS>
static std::string ConstructPhysicalOperatorLogMessage(PhysicalOperatorType operator_type, const PARAMETERS &parameters,
                                                  std::string_view class_p, std::string_view event,
                                                  std::span<const std::pair<std::string_view, std::string_view>> info) {
	child_list_t<Value> child_list = {
	    {"operator_type", magic_enum::enum_name(operator_type)},
	    {"parameters", StringPairIterableToMap(parameters)},
	    {"class", class_p},
	    {"event", event},
	    {"info", StringPairIterableToMap(info)},
	};

	return Value::STRUCT(std::move(child_list)).ToString();
}

std::string PhysicalOperatorLogType::ConstructLogMessage(
    const PhysicalOperator &physical_operator, std::string_view class_p, std::string_view event,
    std::span<const std::pair<std::string_view, std::string_view>> info) {
	return ConstructPhysicalOperatorLogMessage(physical_operator.type, physical_operator.ParamsToString(), class_p,
	                                           event, info);
}

std::string PhysicalOperatorLogType::ConstructLogMessage(PhysicalOperatorType operator_type,
                                                    const std::vector<std::pair<std::string, std::string>> &parameters,
                                                    std::string_view class_p, std::string_view event,
                                                    std::span<const std::pair<std::string_view, std::string_view>> info) {
	return ConstructPhysicalOperatorLogMessage(operator_type, parameters, class_p, event, info);
}

//===--------------------------------------------------------------------===//
// MetricsLogType
//===--------------------------------------------------------------------===//
MetricsLogType::MetricsLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType MetricsLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"metric", LogicalType::VARCHAR},
	    {"value", LogicalType::VARCHAR},
	};
	return LogicalType::STRUCT(child_list);
}

std::string MetricsLogType::ConstructLogMessage(std::string_view metric, const Value &value) {
	child_list_t<Value> child_list = {
	    {"metric", metric},
	    {"value", value.ToString()},
	};
	return Value::STRUCT(std::move(child_list)).ToString();
}

//===--------------------------------------------------------------------===//
// AdaptiveFilterLogType
//===--------------------------------------------------------------------===//
AdaptiveFilterLogType::AdaptiveFilterLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType AdaptiveFilterLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"event", LogicalType::VARCHAR},
	    {"file_path", LogicalType::VARCHAR},
	    {"permutation", LogicalType::VARCHAR},
	    {"info", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
	};
	return LogicalType::STRUCT(child_list);
}

std::string AdaptiveFilterLogType::ConstructLogMessage(const char *event, std::string_view file_path,
                                                  const std::vector<idx_t> &permutation,
                                                  const std::vector<std::pair<std::string, std::string>> &info) {
	auto permutation_str = absl::StrCat("[", absl::StrJoin(permutation, ", "), "]");
	child_list_t<Value> child_list = {
	    {"event", Value(event)},
	    {"file_path", Value(file_path)},
	    {"permutation", Value(std::move(permutation_str))},
	    {"info", StringPairIterableToMap(info)},
	};
	return Value::STRUCT(std::move(child_list)).ToString();
}

//===--------------------------------------------------------------------===//
// ParquetPrefetchLogType
//===--------------------------------------------------------------------===//
ParquetPrefetchLogType::ParquetPrefetchLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType ParquetPrefetchLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"file_path", LogicalType::VARCHAR},
	    {"row_group_id", LogicalType::BIGINT},
	    {"fully_filtered", LogicalType::BOOLEAN},
	    {"strategy", LogicalType::VARCHAR},
	    {"prefetch_groups", LogicalType::LIST(LogicalType::LIST(LogicalType::VARCHAR))},
	    {"minimal_filters", LogicalType::LIST(LogicalType::VARCHAR)},
	    {"accepted_column_gap", LogicalType::UBIGINT},
	};
	return LogicalType::STRUCT(child_list);
}

std::string ParquetPrefetchLogType::ConstructLogMessage(std::string_view file_path, idx_t row_group_id, bool fully_filtered,
                                                   const char *strategy, const std::vector<std::vector<std::string>> &prefetch_groups,
                                                   const std::vector<std::string> &minimal_filters,
                                                   uint64_t accepted_column_gap) {
	std::vector<Value> outer;
	outer.reserve(prefetch_groups.size());
	for (auto &group : prefetch_groups) {
		std::vector<Value> inner;
		inner.reserve(group.size());
		for (auto &name : group) {
			inner.emplace_back(name);
		}
		outer.push_back(Value::LIST(LogicalType::VARCHAR, std::move(inner)));
	}
	std::vector<Value> minimal;
	minimal.reserve(minimal_filters.size());
	for (auto &name : minimal_filters) {
		minimal.emplace_back(name);
	}
	child_list_t<Value> child_list = {
	    {"file_path", Value(file_path)},
	    {"row_group_id", Value::BIGINT(static_cast<int64_t>(row_group_id))},
	    {"fully_filtered", Value::BOOLEAN(fully_filtered)},
	    {"strategy", strategy ? Value(strategy) : Value(LogicalType::VARCHAR)},
	    {"prefetch_groups", Value::LIST(LogicalType::LIST(LogicalType::VARCHAR), std::move(outer))},
	    {"minimal_filters", Value::LIST(LogicalType::VARCHAR, std::move(minimal))},
	    {"accepted_column_gap", Value::UBIGINT(accepted_column_gap)},
	};
	return Value::STRUCT(std::move(child_list)).ToString();
}

//===--------------------------------------------------------------------===//
// AsyncTaskScheduleLogType
//===--------------------------------------------------------------------===//
AsyncTaskScheduleLogType::AsyncTaskScheduleLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType AsyncTaskScheduleLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"pool", LogicalType::VARCHAR},
	    {"task_count", LogicalType::BIGINT},
	};
	return LogicalType::STRUCT(child_list);
}

std::string AsyncTaskScheduleLogType::ConstructLogMessage(std::string_view pool, idx_t task_count) {
	child_list_t<Value> child_list = {
	    {"pool", Value(pool)},
	    {"task_count", Value::BIGINT(static_cast<int64_t>(task_count))},
	};
	return Value::STRUCT(std::move(child_list)).ToString();
}

//===--------------------------------------------------------------------===//
// ProgressVerificationLogType
//===--------------------------------------------------------------------===//
ProgressVerificationLogType::ProgressVerificationLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType ProgressVerificationLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"invariant", LogicalType::VARCHAR},
	    {"operator", LogicalType::VARCHAR},
	    {"pipeline", LogicalType::VARCHAR},
	    {"detail", LogicalType::VARCHAR},
	};
	return LogicalType::STRUCT(child_list);
}

std::string ProgressVerificationLogType::ConstructLogMessage(std::string_view invariant, std::string_view operator_name,
                                                        std::string_view pipeline, std::string_view detail) {
	child_list_t<Value> child_list = {
	    {"invariant", Value(invariant)},
	    {"operator", Value(operator_name)},
	    {"pipeline", Value(pipeline)},
	    {"detail", Value(detail)},
	};
	return Value::STRUCT(std::move(child_list)).ToString();
}

//===--------------------------------------------------------------------===//
// ExternalResourceLogType
//===--------------------------------------------------------------------===//
ExternalResourceLogType::ExternalResourceLogType() : LogType(NAME, LEVEL, GetLogType()) {
}

LogicalType ExternalResourceLogType::GetLogType() {
	child_list_t<LogicalType> child_list = {
	    {"resource_type", LogicalType::VARCHAR},
	    {"resource_name", LogicalType::VARCHAR},
	    {"operation", LogicalType::VARCHAR},
	    {"outcome", LogicalType::VARCHAR},
	    {"error", LogicalType::VARCHAR},
	    {"extra_info", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)},
	};
	return LogicalType::STRUCT(child_list);
}

std::string ExternalResourceLogType::ConstructLogMessage(std::string_view resource_type, std::string_view resource_name,
                                                    std::string_view operation, std::string_view error,
                                                    const Value &extra_info) {
	auto nullable = [](std::string_view s) {
		return s.empty() ? Value(LogicalType::VARCHAR) : Value(s);
	};
	child_list_t<Value> child_list = {
	    {"resource_type", nullable(resource_type)},
	    {"resource_name", nullable(resource_name)},
	    {"operation", Value(operation)},
	    {"outcome", Value(error.empty() ? "ok" : "error")},
	    {"error", nullable(error)},
	    {"extra_info", extra_info},
	};
	return Value::STRUCT(std::move(child_list)).ToString();
}

} // namespace duckdb
