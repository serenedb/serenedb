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

#include "iresearch/common/number_text.hpp"
#include "iresearch/common/text_form.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/types/zone_lut.hpp"
#include "iresearch/formats/text_rows.hpp"

namespace duckdb {

class ClientContext;

namespace datetime {

class Calendar;
class TimeZone;

}  // namespace datetime
struct TimestampComponents;

class TimestampTzZone {
 public:
  TimestampTzZone(std::shared_ptr<const ZoneLUT> lut,
                  std::shared_ptr<const datetime::TimeZone> time_zone,
                  std::shared_ptr<const datetime::Calendar> calendar);
  ~TimestampTzZone();

  static std::shared_ptr<const TimestampTzZone> ForContext(
    ClientContext& context);
  static std::shared_ptr<const TimestampTzZone> ForCalendar(
    const datetime::Calendar& calendar);
  static std::shared_ptr<const TimestampTzZone> ForTimeZone(
    const datetime::TimeZone& time_zone);
  static std::shared_ptr<const TimestampTzZone> WithoutTable(
    const datetime::Calendar& calendar);

  bool Gregorian() const { return !calendar; }
  int32_t LocalFields(timestamp_tz_t instant,
                      TimestampComponents& fields) const;

  int64_t Offset(int64_t instant) const {
    int64_t offset = 0;
    if (lut && lut->TryOffset(instant, offset)) {
      return offset;
    }
    return OffsetMicros(instant);
  }

  bool TryLocal(const timestamp_tz_t* instants, idx_t count,
                timestamp_t* local) const {
    return lut && lut->TryLocal(&instants->value, count, &local->value);
  }

  bool TryDayStart(int64_t local_day, int64_t& instant) const {
    return (lut && lut->TryDayStart(local_day, instant)) ||
           TryResolveMidnight(local_day, instant);
  }

 private:
  int64_t OffsetMicros(int64_t instant) const;
  bool TryResolveMidnight(int64_t local_day, int64_t& instant) const;

  std::shared_ptr<const ZoneLUT> lut;
  std::shared_ptr<const datetime::TimeZone> time_zone;
  std::shared_ptr<const datetime::Calendar> calendar;
  uint64_t id;
};

struct CsvQuoting;
class ByteSet;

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

char* WritePostgresDate(date_t date, char* out);
char* WritePostgresTimestamp(timestamp_t timestamp, char* out);
constexpr idx_t TIMESTAMP_TZ_TEXT_MAX = 64;
char* WritePostgresTimestampTz(timestamp_tz_t instant,
                               const TimestampTzZone* zone, char* out);
char* WriteDuckDBTimestampTz(timestamp_tz_t instant,
                             const TimestampTzZone* zone, char* out);
char* WritePostgresTimestampTz(timestamp_tz_ns_t instant,
                               const TimestampTzZone* zone, char* out);
char* WriteDuckDBTimestampTz(timestamp_tz_ns_t instant,
                             const TimestampTzZone* zone, char* out);

enum class ValueTextSource : uint8_t {
  STRING,
  VALUE,
  CAST,
};

class ValueTextColumn {
 public:
  template<typename FORM>
  static std::string_view Alphabet(LogicalTypeId id);
  static bool HasText(LogicalTypeId id) {
    return !Alphabet<TextForm::DuckDB>(id).empty();
  }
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
