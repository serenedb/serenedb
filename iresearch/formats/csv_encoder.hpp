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
#include <type_traits>

#include "iresearch/common/message_buffer.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/formats/byte_escaper.hpp"
#include "iresearch/formats/csv_grammar.hpp"
#include "iresearch/formats/text_rows.hpp"

namespace duckdb {

class TimestampTzZone;

idx_t CsvEscapes(std::string_view field, char quote, char escape);
idx_t CsvWriteQuoted(char* out, std::string_view field, char quote,
                     char escape);
idx_t CsvQuoteInPlace(char* data, idx_t size, char quote, char escape);
ByteSet CsvWriteSpecials(char delimiter, char quote, char comment = '\0');

struct CsvQuoting {
  char quote;
  char escape;
  bool end_marker = false;
  bool force = false;
  bool empty = false;
  bool null_any_case = false;
  std::string_view null_str;
  const ByteSet* specials;
};

static constexpr uint8_t CSV_CHECK_NULL_ANY_CASE = 1;
static constexpr uint8_t CSV_CHECK_EMPTY = 2;
static constexpr uint8_t CSV_CHECK_END_MARKER = 4;

inline uint8_t CsvQuoteChecks(const CsvQuoting& quoting) {
  return (quoting.null_any_case ? CSV_CHECK_NULL_ANY_CASE : 0) |
         (quoting.empty ? CSV_CHECK_EMPTY : 0) |
         (quoting.end_marker ? CSV_CHECK_END_MARKER : 0);
}

template<typename FN>
[[gnu::always_inline]] inline auto WithCsvQuoteChecks(uint8_t checks, FN&& fn) {
  switch (checks) {
    case 0:
      return fn(std::integral_constant<uint8_t, 0>());
    case 1:
      return fn(std::integral_constant<uint8_t, 1>());
    case 2:
      return fn(std::integral_constant<uint8_t, 2>());
    case 3:
      return fn(std::integral_constant<uint8_t, 3>());
    case 4:
      return fn(std::integral_constant<uint8_t, 4>());
    case 5:
      return fn(std::integral_constant<uint8_t, 5>());
    case 6:
      return fn(std::integral_constant<uint8_t, 6>());
    default:
      return fn(std::integral_constant<uint8_t, 7>());
  }
}

template<uint8_t CHECKS>
[[gnu::always_inline]] inline bool CsvQuotes(const CsvQuoting& quoting,
                                             const ByteSet& specials,
                                             std::string_view field) {
  if constexpr (CHECKS & CSV_CHECK_NULL_ANY_CASE) {
    if (absl::EqualsIgnoreCase(field, quoting.null_str)) {
      return true;
    }
  } else {
    if (field == quoting.null_str) {
      return true;
    }
  }
  if constexpr (CHECKS & CSV_CHECK_EMPTY) {
    if (field.empty()) {
      return true;
    }
  }
  if constexpr (CHECKS & CSV_CHECK_END_MARKER) {
    if (field == "\\.") {
      return true;
    }
  }
  return specials.In(field);
}

template<bool FORCE, uint8_t CHECKS>
[[gnu::always_inline]] inline uint8_t CsvClassify(const CsvQuoting& quoting,
                                                  const ByteSet& specials,
                                                  std::string_view field,
                                                  uint32_t& field_size) {
  if constexpr (!FORCE) {
    if (quoting.quote == '\0' || !CsvQuotes<CHECKS>(quoting, specials, field)) {
      field_size = NumericCast<uint32_t>(field.size());
      return 0;
    }
  }
  const idx_t escapes = CsvEscapes(field, quoting.quote, quoting.escape);
  field_size = NumericCast<uint32_t>(field.size() + 2 + escapes);
  return escapes ? CSV_FIELD_QUOTED | CSV_FIELD_ESCAPED : CSV_FIELD_QUOTED;
}

inline uint8_t CsvClassify(const CsvQuoting& quoting, const ByteSet& specials,
                           std::string_view field, uint32_t& field_size) {
  if (quoting.force && quoting.quote != '\0') {
    return CsvClassify<true, 0>(quoting, specials, field, field_size);
  }
  return WithCsvQuoteChecks(CsvQuoteChecks(quoting), [&](auto checks) {
    return CsvClassify<false, decltype(checks)::value>(quoting, specials, field,
                                                       field_size);
  });
}

inline char* CsvWriteClassified(const CsvQuoting& quoting, char* out,
                                std::string_view field, uint8_t flags) {
  if (!(flags & CSV_FIELD_QUOTED)) {
    memcpy(out, field.data(), field.size());
    return out + field.size();
  }
  if (flags & CSV_FIELD_ESCAPED) {
    return out + CsvWriteQuoted(out, field, quoting.quote, quoting.escape);
  }
  *out++ = quoting.quote;
  memcpy(out, field.data(), field.size());
  out += field.size();
  *out++ = quoting.quote;
  return out;
}

struct CsvEncoding {
  char delimiter;
  char quote;
  char escape;
  bool newline_before;
  const std::string& null_str;
  const std::vector<bool>& force_quote;
  const ByteSet& specials;
  const std::string& newline;
  const TimestampTzZone* zone = nullptr;
};

struct CsvColumnState;

struct CsvEncodeScratch {
  CsvEncodeScratch();
  ~CsvEncodeScratch();
  std::vector<CsvColumnState> states;
  std::vector<TextColumn> columns;
  TextRows rows;
};

void CsvEncodeChunk(const CsvEncoding& encoding, DataChunk& input,
                    message::Buffer& out, bool first_without_before,
                    CsvEncodeScratch& scratch);
void CsvWriteHeader(CsvQuoting quoting, char delimiter,
                    const std::vector<bool>& force_quote,
                    std::span<const Identifier> names, message::Writer& writer);
void CsvEncodeHeader(const CsvEncoding& encoding,
                     const std::vector<Identifier>& names,
                     message::Buffer& out);

}  // namespace duckdb
