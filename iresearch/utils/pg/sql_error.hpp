////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <limits>
#include <source_location>
#include <string>

namespace irs::pg {

struct SqlErrorLocation {
  static constexpr uint32_t kNone = std::numeric_limits<uint32_t>::max();

  uint32_t offset = kNone;
  uint32_t length = 0;

  bool IsValid() const noexcept { return offset != kNone; }
};

struct SqlErrorData {
  SqlErrorData();
  SqlErrorData(const SqlErrorData&);
  SqlErrorData(SqlErrorData&&) noexcept;
  SqlErrorData& operator=(const SqlErrorData&);
  SqlErrorData& operator=(SqlErrorData&&) noexcept;
  ~SqlErrorData();

  int errcode{};
  SqlErrorLocation location;
  std::string errmsg;
  std::string errdetail;
  std::string errhint;
  std::string context;
  std::string schema_name;
  std::string table_name;
  std::string column_name;
  std::string datatype_name;
  std::string constraint_name;
  std::string stack_trace_pointers;
  std::source_location source{};
  int http_status{};
};

enum class NoticeLevel : uint8_t {
  Notice,
  Warning,
  Info,
};

}  // namespace irs::pg
