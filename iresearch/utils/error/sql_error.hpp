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

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"

namespace irs::pg {

struct SqlErrorData {
  int errcode{};
  int cursorpos{-1};
  int cursorlen{};
  bool remote{};
  uint16_t http_status{};
  std::string errmsg;
  std::string errdetail;
  std::string errhint;
  std::string context;
  std::string schema;
  std::string table;
  std::string column;
  std::string datatype;
  std::string constraint;
  std::string stack_pointers;
};

[[gnu::cold]] SqlErrorData TakeSqlError(std::unique_ptr<SqlErrorData> error);

std::string MessageWithDetails(const SqlErrorData& error);
std::string FullMessage(const SqlErrorData& error, std::string_view query = {});

inline bool IsWarning(const SqlErrorData& notice) noexcept {
  return notice.errcode != ERRCODE_SUCCESSFUL_COMPLETION;
}

inline constexpr std::string_view kCanceledByUser =
  "canceling statement due to user request";
inline constexpr std::string_view kStatementTimeout =
  "canceling statement due to statement timeout";

inline constexpr std::string_view kOutOfMemoryAdvice =
  "Possible solutions:\n"
  "* Reducing the number of threads (SET threads=X)\n"
  "* Disabling insertion-order preservation (SET "
  "preserve_insertion_order=false)\n"
  "* Increasing the memory limit (SET memory_limit='...GB' for the session, "
  "SET GLOBAL memory_limit='...GB' for the server)";

inline constexpr size_t kSqlStateSize = 5;

constexpr int PackSqlState(std::string_view state) noexcept {
  return state.size() == kSqlStateSize
           ? MAKE_SQLSTATE(state[0], state[1], state[2], state[3], state[4])
           : ERRCODE_SUCCESSFUL_COMPLETION;
}

constexpr void UnpackSqlState(char* out, int sql_state) noexcept {
  for (size_t i = 0; i != kSqlStateSize; ++i) {
    out[i] = static_cast<char>(PGUNSIXBIT(sql_state));
    sql_state >>= 6;
  }
}

constexpr int ErrcodeForFileAccess(int error) noexcept {
  switch (error) {
    case EPERM:
    case EACCES:
    case EROFS:
      return ERRCODE_INSUFFICIENT_PRIVILEGE;
    case ENOENT:
      return ERRCODE_UNDEFINED_FILE;
    case EEXIST:
      return ERRCODE_DUPLICATE_FILE;
    case ENOTDIR:
    case EISDIR:
    case ENOTEMPTY:
      return ERRCODE_WRONG_OBJECT_TYPE;
    case ENOSPC:
      return ERRCODE_DISK_FULL;
    case ENOMEM:
      return ERRCODE_OUT_OF_MEMORY;
    case ENFILE:
    case EMFILE:
      return ERRCODE_INSUFFICIENT_RESOURCES;
    case ENAMETOOLONG:
      return ERRCODE_FILE_NAME_TOO_LONG;
    default:
      return ERRCODE_IO_ERROR;
  }
}

}  // namespace irs::pg
