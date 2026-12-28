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

#include <string>

#include "iresearch/utils/error/errcodes.hpp"

namespace irs::pg {

struct SqlErrorData {
  int errcode{};
  int cursorpos{-1};
  std::string errmsg;
  std::string errdetail;
  std::string errhint;
  std::string context;
  std::string schema;
  std::string table;
  std::string column;
  std::string constraint;
};

inline bool IsWarning(const SqlErrorData& notice) noexcept {
  return notice.errcode != ERRCODE_SUCCESSFUL_COMPLETION;
}

}  // namespace irs::pg
