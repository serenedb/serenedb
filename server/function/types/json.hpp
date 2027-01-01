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

#include <simdjson.h>

#include <string_view>

#include "iresearch/utils/json/document.hpp"

namespace irs::pg {

[[noreturn]] void ThrowInvalidJson(std::string_view detail);

[[noreturn]] void ThrowInvalidJson(simdjson::error_code error);

[[noreturn]] void ThrowNulInJson();

[[noreturn]] void ThrowNotJsonObject(bool array);

[[noreturn]] void ThrowNotJsonArray(std::string_view key,
                                    std::string_view element);

inline std::string_view CheckJsonText(std::string_view text) {
  if (text.contains('\0')) [[unlikely]] {
    ThrowNulInJson();
  }
  return text;
}

void ValidateJson(duckdb::JSONTreeParser& parser, std::string_view text);

}  // namespace irs::pg
