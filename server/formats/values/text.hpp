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

#include <charconv>
#include <cmath>
#include <limits>
#include <string_view>

#include "iresearch/types/text/form.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/text/timestamp.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/rows/writer.hpp"

namespace duckdb {

struct ValueTextFraming {
  std::string_view null_text;
  const TimestampTzZone* zone = nullptr;
  char escaped_delimiter = '\0';
  int8_t extra_float_digits = 1;
  const CsvQuoting* csv = nullptr;
  const ByteSet* quote_specials = nullptr;
  std::string_view wrap;
};

struct ValueTextState {
  const UnifiedVectorFormat* data = nullptr;
  ValueTextFraming framing;
  uint8_t width = 0;
  uint8_t scale = 0;
  NumberText::IntegerChoice choice{false, true};
  int digits = 0;
};

inline bool PostgresFloatShortest(int8_t extra_float_digits) {
  return extra_float_digits > 0;
}

template<typename T>
inline int PostgresFloatDigits(int8_t extra_float_digits) {
  return std::max<int>(0,
                       std::numeric_limits<T>::digits10 + extra_float_digits);
}

template<typename T>
inline char* WritePostgresFloatDigits(T value, int digits, char* out) {
  if (std::isnan(value) || std::isinf(value)) {
    return NumberText::WriteFloat<NumberText::Postgres>(value, out);
  }
  return std::to_chars(out, out + NumberText::SLACK, value,
                       std::chars_format::general, digits)
    .ptr;
}

enum class ValueTextSource : uint8_t {
  STRING,
  VALUE,
  CAST,
};

class ValueTextColumn {
 public:
  static std::string_view Alphabet(LogicalTypeId id);
  static bool HasText(LogicalTypeId id) { return !Alphabet(id).empty(); }
  static bool Supports(const LogicalType& type) {
    return !type.Base().IsNamed() && HasText(type.id());
  }
  static ValueTextSource Source(const LogicalType& type) {
    if (type.id() == LogicalTypeId::VARCHAR) {
      return ValueTextSource::STRING;
    }
    return Supports(type) ? ValueTextSource::VALUE : ValueTextSource::CAST;
  }

  template<typename FORM>
  TextColumn Bind(const LogicalType& type, const UnifiedVectorFormat& data,
                  const ValueTextFraming& framing);

 private:
  ValueTextState state;
  TextRenderedColumn rendered;
};

}  // namespace duckdb
