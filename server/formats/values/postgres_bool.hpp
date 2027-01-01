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

#include <absl/strings/match.h>

#include <span>
#include <string_view>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

// The values PostgreSQL takes for a Boolean option: 1, on and true, or 0, off
// and false, in any case.
inline bool ParsePostgresBool(std::string_view text, bool& result) {
  for (auto word : {"1", "on", "true"}) {
    if (absl::EqualsIgnoreCase(text, word)) {
      result = true;
      return true;
    }
  }
  for (auto word : {"0", "off", "false"}) {
    if (absl::EqualsIgnoreCase(text, word)) {
      result = false;
      return true;
    }
  }
  return false;
}

inline bool ParsePostgresBoolOption(std::span<const Value> values,
                                    std::string_view option) {
  if (values.empty()) {
    return true;
  }
  bool result;
  if (!ParsePostgresBool(values[0].ToString(), result)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(option, " requires a Boolean value"));
  }
  return result;
}

}  // namespace duckdb
