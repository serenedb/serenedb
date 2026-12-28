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

#include <string>
#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/log/logging.hpp"

namespace duckdb {

struct FileHandle;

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

}  // namespace duckdb
