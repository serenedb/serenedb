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
#include "server/database/logging/log_type.hpp"
#include "iresearch/utils/log/logging.hpp"
#include <string>
#include <string_view>

namespace duckdb {

class ClickHouseQueryLogType final : public LogType {
 public:
  static constexpr const char* NAME = "ClickHouseQueryLog";
  static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

  ClickHouseQueryLogType() : LogType{NAME, LEVEL, GetLogType()} {}

  static std::string ConstructLogMessage(std::string_view query,
                                         int64_t duration);
  static LogicalType GetLogType();
};

}  // namespace duckdb
