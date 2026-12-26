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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/common/optional_idx.hpp"

namespace duckdb {

enum class LogLevel : uint8_t {
  LOG_TRACE = 10,
  LOG_DEBUG = 20,
  LOG_INFO = 30,
  LOG_WARNING = 40,
  LOG_ERROR = 50,
  LOG_FATAL = 60,
};

enum class LogContextScope : uint8_t {
  DATABASE,
  CONNECTION,
  THREAD,
};

enum class LogMode : uint8_t {
  LEVEL_ONLY,
  DISABLE_SELECTED,
  ENABLE_SELECTED,
};

struct LogConfig {
  static constexpr std::string_view IN_MEMORY_STORAGE_NAME = "memory";
  static constexpr std::string_view STDOUT_STORAGE_NAME = "stdout";
  static constexpr std::string_view FILE_STORAGE_NAME = "file";

  static constexpr auto DEFAULT_LOG_LEVEL = LogLevel::LOG_INFO;
  static constexpr auto DEFAULT_LOG_STORAGE = IN_MEMORY_STORAGE_NAME;

  bool ShouldLog(std::string_view type, LogLevel asked) const noexcept {
    return enabled && asked >= level &&
           (mode == LogMode::LEVEL_ONLY || Selects(type));
  }

  bool Selects(std::string_view type) const noexcept;

  bool operator==(const LogConfig&) const = default;

  bool enabled = false;
  LogMode mode = LogMode::LEVEL_ONLY;
  LogLevel level = DEFAULT_LOG_LEVEL;
  std::string storage{DEFAULT_LOG_STORAGE};
  std::vector<std::string> enabled_log_types;
  std::vector<std::string> disabled_log_types;
};

struct LoggingContext {
  LogContextScope scope;
  optional_idx thread_id;
  optional_idx connection_id;
  optional_idx transaction_id;
  optional_idx query_id;
};

struct LogOrigin {
  LoggingContext context;
  uint64_t id = 0;
  uint64_t written_to = 0;
};

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<duckdb::LogLevel>(
  duckdb::LogLevel value) noexcept {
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

}  // namespace magic_enum
