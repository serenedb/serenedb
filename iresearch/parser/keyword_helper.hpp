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

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/simplified_token.hpp"

namespace duckdb {

class KeywordHelper final {
 public:
  static KeywordCategory KeywordCategoryType(std::string_view text);
  static bool NamesColumns(std::string_view word);
  static std::string WriteQuotedAndEscaped(std::string_view text, char quote);
  static void AppendQuotedAndEscaped(std::string* out, std::string_view text,
                                     char quote);
};

}  // namespace duckdb
