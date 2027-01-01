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

#include <span>
#include <string>
#include <string_view>

#include "iresearch/types/name/identifier.hpp"

namespace duckdb {

bool IsPlainWord(std::string_view text);
bool IsTakenByPostgres(std::string_view word);

void AppendQuoted(std::string* out, std::string_view text, char quote,
                  char escape);
inline void AppendQuoted(std::string* out, std::string_view text, char quote) {
  AppendQuoted(out, text, quote, quote);
}
std::string Quoted(std::string_view text, char quote);

class SQLIdentifier {
 public:
  //! Emits an optionally quoted identifier including required escapes (i.e.
  //! ident -> ident, table -> "table")
  static std::string ToString(std::string_view identifier);
};

class SQLLabel {
 public:
  static std::string ToString(std::string_view label);
};

class SQLQuotedIdentifier {
 public:
  static std::string ToString(std::string_view identifier) {
    return Quoted(identifier, '"');
  }
};

class SQLString {
 public:
  //! Emits a quoted string literal including required escapes (i.e. ident ->
  //! 'ident')
  static std::string ToString(std::string_view literal) {
    return Quoted(literal, '\'');
  }
};

struct SQLIdentifierFormatter {
  void operator()(std::string* out, std::string_view identifier) const;
};

std::string IdentifierPathToSQL(std::span<const Identifier> path);

struct SQLStringFormatter {
  void operator()(std::string* out, std::string_view literal) const;
};

}  // namespace duckdb
