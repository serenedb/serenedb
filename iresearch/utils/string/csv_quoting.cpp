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

#include "iresearch/utils/string/csv_quoting.hpp"

namespace duckdb {

idx_t CsvWriteQuoted(char* out, std::string_view field, char quote,
                     char escape) {
  char* cursor = out;
  *cursor++ = quote;
  if (escape == '\0') {
    memcpy(cursor, field.data(), field.size());
    cursor += field.size();
  } else {
    cursor = WritePrefixed(cursor, field, MatchAny(quote, escape), escape);
  }
  *cursor++ = quote;
  return NumericCast<idx_t>(cursor - out);
}

idx_t CsvQuoteInPlace(char* data, idx_t size, char quote, char escape) {
  const idx_t escapes = CsvEscapes(std::string_view(data, size), quote, escape);
  data[size + escapes + 1] = quote;
  PrefixInPlace(data, size, escapes, 1, MatchAny(quote, escape), escape);
  *data = quote;
  return size + escapes + 2;
}

ByteSet CsvWriteSpecials(char delimiter, char quote, char comment) {
  ByteSet specials;
  specials.Add('\n');
  specials.Add('\r');
  if (comment != '\0') {
    specials.Add(comment);
  }
  specials.Add(delimiter);
  specials.Add(quote);
  return specials;
}

}  // namespace duckdb
