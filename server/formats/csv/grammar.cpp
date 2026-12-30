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

#include "server/formats/csv/grammar.hpp"

#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

CsvGrammar CsvGrammar::For(const CSVStateMachine& state_machine) {
  CsvGrammar grammar;
  auto& dialect = state_machine.dialect_options.state_machine_options;
  const auto delimiter = dialect.delimiter.GetValue();
  grammar.delimiter_size =
    std::min<idx_t>(std::max<idx_t>(delimiter.size(), 1), 4);
  for (idx_t i = 0; i < grammar.delimiter_size && i < delimiter.size(); i++) {
    grammar.delimiter[i] = delimiter[i];
  }
  grammar.quote = dialect.quote.GetValue();
  grammar.escape = dialect.escape.GetValue();
  grammar.comment = dialect.comment.GetValue();
  grammar.new_line = dialect.new_line.GetValue();
  grammar.strict_mode = dialect.strict_mode.GetValue();
  grammar.carry_on_newline = grammar.new_line == NewLineIdentifier::CARRY_ON;
  grammar.empty_space = grammar.delimiter[0] != ' ';
  grammar.trim_quoted_spaces = grammar.empty_space && grammar.quote != ' ' &&
                               grammar.escape != ' ' && grammar.comment != ' ';
  grammar.quoted_escape =
    grammar.escape != '\0' && grammar.escape != grammar.quote;
  grammar.unquoted_escape = grammar.quoted_escape && !grammar.strict_mode;
  for (idx_t i = 0; i < grammar.delimiter_size; i++) {
    for (idx_t j = i + 1; j < grammar.delimiter_size; j++) {
      grammar.distinct_delimiter = grammar.distinct_delimiter &&
                                   grammar.delimiter[i] != grammar.delimiter[j];
    }
  }
  return grammar;
}

bool CsvStripsThousands(const LogicalType& type, char separator) {
  return separator != '\0' &&
         (type.IsNumeric() || type.id() == LogicalTypeId::BIGNUM);
}

std::string_view CsvStripThousands(std::string_view value, char separator,
                                   char* out) {
  const char* end =
    RewriteSpecials(out, value, MatchAny(separator),
                    [](char*&, idx_t at) -> idx_t { return at + 1; });
  return {out, static_cast<size_t>(end - out)};
}

std::string_view CsvNumberText(const LogicalType& type, std::string_view value,
                               char separator, std::string& buffer) {
  if (!CsvStripsThousands(type, separator)) {
    return value;
  }
  std::string_view result;
  buffer.resize_and_overwrite(value.size(), [&](char* out, size_t) {
    result = CsvStripThousands(value, separator, out);
    return result.size();
  });
  return result;
}

}  // namespace duckdb
