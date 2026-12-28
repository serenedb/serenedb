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

#pragma once

#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/log/logging.hpp"

namespace duckdb {

class PhysicalOperator;
class Value;
struct FileHandle;
enum class PhysicalOperatorType : uint8_t;

struct LogType {
  std::string_view name;
  LogLevel level;
  LogicalType type;
};

struct DefaultLogType {
  static constexpr std::string_view NAME = "";
  static constexpr auto LEVEL = LogLevel::LOG_INFO;

  static LogicalType GetLogType() { return LogicalType::VARCHAR; }
};

struct QueryLogType {
  static constexpr std::string_view NAME = "QueryLog";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType() { return LogicalType::VARCHAR; }
  static std::string_view ConstructLogMessage(std::string_view query) {
    return query;
  }
};

struct FileSystemLogType {
  static constexpr std::string_view NAME = "FileSystem";
  static constexpr auto LEVEL = LogLevel::LOG_TRACE;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(const FileHandle& handle,
                                         std::string_view op);
  static std::string ConstructLogMessage(const FileHandle& handle,
                                         std::string_view op, int64_t bytes,
                                         uint64_t pos);
};

struct HTTPFSInfoLogType {
  static constexpr std::string_view NAME = "HTTPFSInfo";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType() { return LogicalType::VARCHAR; }
};

struct HTTPLogType {
  static constexpr std::string_view NAME = "HTTP";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType();
};

struct PhysicalOperatorLogType {
  static constexpr std::string_view NAME = "PhysicalOperator";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(
    const PhysicalOperator& op, std::string_view source, std::string_view event,
    std::span<const std::pair<std::string_view, std::string_view>> info);
  static std::string ConstructLogMessage(
    PhysicalOperatorType type,
    std::span<const std::pair<std::string, std::string>> parameters,
    std::string_view source, std::string_view event,
    std::span<const std::pair<std::string_view, std::string_view>> info);
};

struct MetricsLogType {
  static constexpr std::string_view NAME = "Metrics";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(std::string_view metric,
                                         const Value& value);
};

struct AdaptiveFilterLogType {
  static constexpr std::string_view NAME = "AdaptiveFilter";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(
    std::string_view event, std::string_view file_path,
    std::span<const idx_t> permutation,
    std::span<const std::pair<std::string, std::string>> info);
};

struct ParquetPrefetchLogType {
  static constexpr std::string_view NAME = "ParquetPrefetch";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(
    std::string_view file_path, idx_t row_group_id, bool fully_filtered,
    const char* strategy, std::span<const std::vector<std::string>> groups,
    std::span<const std::string> minimal_filters, uint64_t accepted_column_gap);
};

struct AsyncTaskScheduleLogType {
  static constexpr std::string_view NAME = "AsyncTaskSchedule";
  static constexpr auto LEVEL = LogLevel::LOG_DEBUG;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(std::string_view pool, idx_t tasks);
};

struct ProgressVerificationLogType {
  static constexpr std::string_view NAME = "ProgressVerification";
  static constexpr auto LEVEL = LogLevel::LOG_INFO;

  static LogicalType GetLogType();
  static std::string ConstructLogMessage(std::string_view invariant,
                                         std::string_view op,
                                         std::string_view pipeline,
                                         std::string_view detail);
};

}  // namespace duckdb
