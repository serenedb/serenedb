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

#include <cstdint>
#include <cstring>
#include <string_view>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

enum CsvFieldFlags : uint8_t {
  CSV_FIELD_QUOTED = 1,
  CSV_FIELD_ESCAPED = 2,
};

inline idx_t CsvEscapes(std::string_view field, char quote, char escape) {
  return escape == '\0' ? 0 : CountSpecials(field, MatchAny(quote, escape));
}
idx_t CsvWriteQuoted(char* out, std::string_view field, char quote,
                     char escape);
idx_t CsvQuoteInPlace(char* data, idx_t size, char quote, char escape);
ByteSet CsvWriteSpecials(char delimiter, char quote, char comment = '\0');

struct CsvQuoting {
  char quote;
  char escape;
  bool end_marker = false;
  bool force = false;
  std::string_view null_str;
  const ByteSet* specials;
};

template<bool EndMarker>
IRS_FORCE_INLINE inline bool CsvQuotes(const CsvQuoting& quoting,
                                       const ByteSet& specials,
                                       std::string_view field) {
  if constexpr (EndMarker) {
    if (field == "\\.") {
      return true;
    }
  }
  return field == quoting.null_str || specials.In(field);
}

template<bool Force, bool EndMarker>
IRS_FORCE_INLINE inline uint8_t CsvClassify(const CsvQuoting& quoting,
                                            const ByteSet& specials,
                                            std::string_view field,
                                            uint32_t& field_size) {
  if constexpr (!Force) {
    if (quoting.quote == '\0' ||
        !CsvQuotes<EndMarker>(quoting, specials, field)) {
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
    return CsvClassify<true, false>(quoting, specials, field, field_size);
  }
  return irs::Resolve(quoting.end_marker, [&]<bool EndMarker> IRS_FORCE_INLINE {
    return CsvClassify<false, EndMarker>(quoting, specials, field, field_size);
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

}  // namespace duckdb
