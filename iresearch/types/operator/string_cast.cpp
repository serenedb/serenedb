////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/operator/string_cast.hpp"

#include "fmt/compile.h"
#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/temporal_cast.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Cast Numeric -> String
//===--------------------------------------------------------------------===//
template<>
string_t StringCast::Operation(bool input, StringHeap& heap) {
  if (input) {
    return heap.AddString("true", 4);
  } else {
    return heap.AddString("false", 5);
  }
}

template<>
string_t StringCast::Operation(int8_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<int8_t>(input, heap);
}

template<>
string_t StringCast::Operation(int16_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<int16_t>(input, heap);
}
template<>
string_t StringCast::Operation(int32_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<int32_t>(input, heap);
}

template<>
string_t StringCast::Operation(int64_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<int64_t>(input, heap);
}
template<>
duckdb::string_t StringCast::Operation(uint8_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<uint8_t>(input, heap);
}
template<>
duckdb::string_t StringCast::Operation(uint16_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<uint16_t>(input, heap);
}
template<>
duckdb::string_t StringCast::Operation(uint32_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<uint32_t>(input, heap);
}
template<>
duckdb::string_t StringCast::Operation(uint64_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<uint64_t>(input, heap);
}
template<>
duckdb::string_t StringCast::Operation(hugeint_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned<hugeint_t>(input, heap);
}

template<typename T>
static string_t FormatFloatingPoint(T input, StringHeap& heap) {
  return StringVector::WriteToHeap(
    heap.GetAllocator(), NumberText::SLACK, [&](char* buffer) {
      return NumericCast<idx_t>(
        NumberText::WriteFloat<NumberText::DuckDB>(input, buffer) - buffer);
    });
}

template<>
string_t StringCast::Operation(float input, StringHeap& heap) {
  return FormatFloatingPoint(input, heap);
}

template<>
string_t StringCast::Operation(double input, StringHeap& heap) {
  return FormatFloatingPoint(input, heap);
}

template<>
string_t StringCast::Operation(interval_t input, StringHeap& heap) {
  return StringVector::WriteToHeap(
    heap.GetAllocator(), IntervalToStringCast::MAX_LENGTH,
    [&](char* buffer) { return IntervalToStringCast::Format(input, buffer); });
}

template<>
duckdb::string_t StringCast::Operation(uhugeint_t input, StringHeap& heap) {
  return NumericHelper::FormatSigned(input, heap);
}

idx_t DateToStringCast::Write(date_t input, char* data) {
  if (!input.IsFinite()) {
    const auto text = Date::ToInfinity(input);
    memcpy(data, text.data(), text.size());
    return text.size();
  }
  if (input.days >= CIVIL_FOUR_DIGIT_MIN_DAYS &&
      input.days <= CIVIL_FOUR_DIGIT_MAX_DAYS) {
    return FormatCivilDate(data, input.days);
  }
  int32_t year;
  int32_t month;
  int32_t day;
  Date::Convert(input, year, month, day);
  return WriteFields(year, month, day, data);
}

idx_t DateToStringCast::WriteFields(int32_t year, int32_t month, int32_t day,
                                    char* data) {
  if (year >= 1 && year <= 9999) {
    return WriteCivilDate(data, static_cast<uint32_t>(year),
                          static_cast<uint32_t>(month),
                          static_cast<uint32_t>(day));
  }
  idx_t year_length;
  bool add_bc;
  const auto length = YearLength(year, year_length, add_bc);
  Format(data, year, month, day, year_length, add_bc);
  return length;
}

template<>
duckdb::string_t StringCast::Operation(date_t input, StringHeap& heap) {
  return StringVector::WriteToHeap(
    heap.GetAllocator(), DateToStringCast::MAX_LENGTH,
    [&](char* data) { return DateToStringCast::Write(input, data); });
}

template<uint32_t FRACTION_DIGITS>
static idx_t WriteTime(int64_t value, int64_t units_per_hour, char* data) {
  const auto time = static_cast<uint64_t>(value);
  if (time >= 100 * static_cast<uint64_t>(units_per_hour)) [[unlikely]] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Time ", value, " is out of range"));
  }
  return WriteCivilTime<FRACTION_DIGITS>(data, time);
}

idx_t TimeToStringCast::Write(dtime_t time, char* data) {
  return WriteTime<6>(time.value, Interval::MICROS_PER_HOUR, data);
}

idx_t TimeToStringCast::Write(dtime_ns_t time, char* data) {
  return WriteTime<9>(
    time.value, Interval::MICROS_PER_HOUR * Interval::NANOS_PER_MICRO, data);
}

template<typename T>
duckdb::string_t StringAsTime(const T input, StringHeap& heap) {
  return StringVector::WriteToHeap(
    heap.GetAllocator(), TimeToStringCast::MAX_LENGTH,
    [&](char* data) { return TimeToStringCast::Write(input, data); });
}

template<>
duckdb::string_t StringCast::Operation(dtime_t input, StringHeap& heap) {
  return StringAsTime(input, heap);
}

template<>
duckdb::string_t StringCast::Operation(dtime_ns_t input, StringHeap& heap) {
  return StringAsTime(input, heap);
}

template<typename T>
static idx_t WriteTimestamp(const T& input, char* data) {
  if (!input.IsFinite()) {
    const auto text = Date::ToInfinity(input);
    memcpy(data, text.data(), text.size());
    return text.size();
  }

  constexpr bool NANOS = T::PRECISION == timestamp_ns_t::PRECISION;
  constexpr int64_t PER_DAY =
    NANOS ? CIVIL_NANOS_PER_DAY : CIVIL_MICROS_PER_DAY;
  using Instant = std::conditional_t<NANOS, timestamp_ns_t, timestamp_us_t>;
  const auto instant = Cast::Operation<T, Instant>(input).value;
  auto size = FormatCivilInstant<PER_DAY>(data, instant);
  if (size == 0) [[unlikely]] {
    int64_t days;
    int64_t time;
    SplitCivilDays<PER_DAY>(instant, days, time);
    size = DateToStringCast::Write(date_t(static_cast<int32_t>(days)), data);
    data[size++] = ' ';
    size +=
      WriteCivilTime<NANOS ? 9 : 6>(data + size, static_cast<uint64_t>(time));
  }
  if constexpr (T::TIMEZONED) {
    memcpy(data + size, "+00", 3);
    size += 3;
  }
  return size;
}

template<typename T>
duckdb::string_t StringFromTimestamp(const T& input, StringHeap& heap) {
  return StringVector::WriteToHeap(
    heap.GetAllocator(), TimestampToStringCast::MAX_LENGTH,
    [&](char* data) { return WriteTimestamp(input, data); });
}

idx_t TimestampToStringCast::Write(timestamp_t timestamp, char* data) {
  return WriteTimestamp(timestamp, data);
}

idx_t TimestampToStringCast::Write(timestamp_ns_t timestamp, char* data) {
  return WriteTimestamp(timestamp, data);
}

template<>
duckdb::string_t StringCast::Operation(timestamp_t input, StringHeap& heap) {
  return StringFromTimestamp<timestamp_t>(input, heap);
}

template<>
duckdb::string_t StringCast::Operation(timestamp_sec_t input,
                                       StringHeap& heap) {
  return Operation(TemporalCast::FromTimestamp<timestamp_t>(input), heap);
}

template<>
duckdb::string_t StringCast::Operation(timestamp_ms_t input, StringHeap& heap) {
  return Operation(TemporalCast::FromTimestamp<timestamp_t>(input), heap);
}

template<>
duckdb::string_t StringCast::Operation(timestamp_ns_t input, StringHeap& heap) {
  return StringFromTimestamp<timestamp_ns_t>(input, heap);
}

template<>
duckdb::string_t StringCast::Operation(duckdb::string_t input,
                                       StringHeap& heap) {
  return heap.CopyBlob(input);
}

idx_t TimeTzToStringCast::Write(dtime_tz_t value, char* data) {
  const auto length = TimeToStringCast::Write(value.time(), data);
  return length + Time::WriteUTCOffset(value.offset(), data + length);
}

template<>
string_t StringCast::Operation(dtime_tz_t input, StringHeap& heap) {
  return StringVector::WriteToHeap(
    heap.GetAllocator(), TimeTzToStringCast::MAX_LENGTH,
    [&](char* data) { return TimeTzToStringCast::Write(input, data); });
}

template<>
string_t StringCast::Operation(timestamp_tz_t input, StringHeap& heap) {
  return StringFromTimestamp<timestamp_tz_t>(input, heap);
}

template<>
string_t StringCast::Operation(timestamp_tz_ns_t input, StringHeap& heap) {
  return StringFromTimestamp<timestamp_tz_ns_t>(input, heap);
}

}  // namespace duckdb
