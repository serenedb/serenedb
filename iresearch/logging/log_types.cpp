////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <utility>

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/logging/log_type.hpp"

namespace duckdb {
namespace {

LogicalType TextMap() {
  return LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
}

Value MapOf(const auto& pairs) {
  std::vector<Value> keys;
  std::vector<Value> values;
  for (const auto& [key, value] : pairs) {
    keys.emplace_back(std::string_view{key});
    values.emplace_back(std::string_view{value});
  }
  return Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR,
                    std::move(keys), std::move(values));
}

Value ListOf(std::span<const std::string> names) {
  return Value::LIST(LogicalType::VARCHAR,
                     std::vector<Value>(names.begin(), names.end()));
}

std::string MessageOf(child_list_t<Value> fields) {
  return Value::STRUCT(std::move(fields)).ToString();
}

std::string OperatorMessage(
  PhysicalOperatorType type, const auto& parameters, std::string_view source,
  std::string_view event,
  std::span<const std::pair<std::string_view, std::string_view>> info) {
  return MessageOf({
    {"operator_type", magic_enum::enum_name(type)},
    {"parameters", MapOf(parameters)},
    {"class", source},
    {"event", event},
    {"info", MapOf(info)},
  });
}

std::string FileMessage(const FileHandle& handle, std::string_view op,
                        std::string_view position) {
  return absl::StrCat("{\"fs\":\"", handle.file_system.GetName(),
                      "\",\"path\":",
                      JSONStringWriter::EscapedString(handle.path),
                      ",\"op\":\"", op, "\"", position, "}");
}

}  // namespace

LogicalType FileSystemLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"fs", LogicalType::VARCHAR},
    {"path", LogicalType::VARCHAR},
    {"op", LogicalType::VARCHAR},
    {"bytes", LogicalType::BIGINT},
    {"pos", LogicalType::BIGINT},
  });
}

std::string FileSystemLogType::ConstructLogMessage(const FileHandle& handle,
                                                   std::string_view op) {
  return FileMessage(handle, op, "");
}

std::string FileSystemLogType::ConstructLogMessage(const FileHandle& handle,
                                                   std::string_view op,
                                                   int64_t bytes,
                                                   uint64_t pos) {
  return FileMessage(
    handle, op,
    absl::StrCat(",\"bytes\":\"", bytes, "\",\"pos\":\"", pos, "\""));
}

LogicalType HTTPLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"request", LogicalType::STRUCT({
                  {"type", LogicalType::VARCHAR},
                  {"url", LogicalType::VARCHAR},
                  {"start_time", LogicalType::TIMESTAMP_TZ},
                  {"duration_ms", LogicalType::BIGINT},
                  {"request_body_length", LogicalType::UBIGINT},
                  {"headers", TextMap()},
                })},
    {"response", LogicalType::STRUCT({
                   {"status", LogicalType::VARCHAR},
                   {"reason", LogicalType::VARCHAR},
                   {"headers", TextMap()},
                 })},
  });
}

LogicalType PhysicalOperatorLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"operator_type", LogicalType::VARCHAR},
    {"parameters", TextMap()},
    {"class", LogicalType::VARCHAR},
    {"event", LogicalType::VARCHAR},
    {"info", TextMap()},
  });
}

std::string PhysicalOperatorLogType::ConstructLogMessage(
  const PhysicalOperator& op, std::string_view source, std::string_view event,
  std::span<const std::pair<std::string_view, std::string_view>> info) {
  return OperatorMessage(op.type, op.ParamsToString(), source, event, info);
}

std::string PhysicalOperatorLogType::ConstructLogMessage(
  PhysicalOperatorType type,
  std::span<const std::pair<std::string, std::string>> parameters,
  std::string_view source, std::string_view event,
  std::span<const std::pair<std::string_view, std::string_view>> info) {
  return OperatorMessage(type, parameters, source, event, info);
}

LogicalType MetricsLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"metric", LogicalType::VARCHAR},
    {"value", LogicalType::VARCHAR},
  });
}

std::string MetricsLogType::ConstructLogMessage(std::string_view metric,
                                                const Value& value) {
  return MessageOf({
    {"metric", metric},
    {"value", value.ToString()},
  });
}

LogicalType AdaptiveFilterLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"event", LogicalType::VARCHAR},
    {"file_path", LogicalType::VARCHAR},
    {"permutation", LogicalType::VARCHAR},
    {"info", TextMap()},
  });
}

std::string AdaptiveFilterLogType::ConstructLogMessage(
  std::string_view event, std::string_view file_path,
  std::span<const idx_t> permutation,
  std::span<const std::pair<std::string, std::string>> info) {
  return MessageOf({
    {"event", event},
    {"file_path", file_path},
    {"permutation",
     absl::StrCat("[", absl::StrJoin(permutation, ", "), "]")},
    {"info", MapOf(info)},
  });
}

LogicalType ParquetPrefetchLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"file_path", LogicalType::VARCHAR},
    {"row_group_id", LogicalType::BIGINT},
    {"fully_filtered", LogicalType::BOOLEAN},
    {"strategy", LogicalType::VARCHAR},
    {"prefetch_groups",
     LogicalType::LIST(LogicalType::LIST(LogicalType::VARCHAR))},
    {"minimal_filters", LogicalType::LIST(LogicalType::VARCHAR)},
    {"accepted_column_gap", LogicalType::UBIGINT},
  });
}

std::string ParquetPrefetchLogType::ConstructLogMessage(
  std::string_view file_path, idx_t row_group_id, bool fully_filtered,
  const char* strategy, std::span<const std::vector<std::string>> groups,
  std::span<const std::string> minimal_filters, uint64_t accepted_column_gap) {
  std::vector<Value> prefetched;
  prefetched.reserve(groups.size());
  for (const auto& group : groups) {
    prefetched.push_back(ListOf(group));
  }
  return MessageOf({
    {"file_path", file_path},
    {"row_group_id", Value::BIGINT(static_cast<int64_t>(row_group_id))},
    {"fully_filtered", Value::BOOLEAN(fully_filtered)},
    {"strategy", strategy ? Value{strategy} : Value{LogicalType::VARCHAR}},
    {"prefetch_groups", Value::LIST(LogicalType::LIST(LogicalType::VARCHAR),
                                    std::move(prefetched))},
    {"minimal_filters", ListOf(minimal_filters)},
    {"accepted_column_gap", Value::UBIGINT(accepted_column_gap)},
  });
}

LogicalType AsyncTaskScheduleLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"pool", LogicalType::VARCHAR},
    {"task_count", LogicalType::BIGINT},
  });
}

std::string AsyncTaskScheduleLogType::ConstructLogMessage(std::string_view pool,
                                                          idx_t tasks) {
  return MessageOf({
    {"pool", pool},
    {"task_count", Value::BIGINT(static_cast<int64_t>(tasks))},
  });
}

LogicalType ProgressVerificationLogType::GetLogType() {
  return LogicalType::STRUCT({
    {"invariant", LogicalType::VARCHAR},
    {"operator", LogicalType::VARCHAR},
    {"pipeline", LogicalType::VARCHAR},
    {"detail", LogicalType::VARCHAR},
  });
}

std::string ProgressVerificationLogType::ConstructLogMessage(
  std::string_view invariant, std::string_view op, std::string_view pipeline,
  std::string_view detail) {
  return MessageOf({
    {"invariant", invariant},
    {"operator", op},
    {"pipeline", pipeline},
    {"detail", detail},
  });
}

}  // namespace duckdb
