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

#include <string_view>

#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/formats/values/input_error.hpp"

namespace irs::pg {

template<typename T>
T ParseInteger(std::string_view type, std::string_view text) {
  T value;
  const auto parsed = duckdb::TextParse::Integer<duckdb::TextForm::Postgres>(
    text.data(), text.size(), text.data() + text.size(), value);
  if (!parsed.Ok()) [[unlikely]] {
    irs::ThrowSqlError(parsed.OutOfRange() ? OutOfRange(type, text)
                                           : InvalidSyntax(type, text));
  }
  return value;
}

}  // namespace irs::pg
