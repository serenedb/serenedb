////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/operator/string_cast.hpp"

#include "fmt/compile.h"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/types/cast_helpers.hpp"
#include "iresearch/common/types/civil_date.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/string_heap.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"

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
  return UhugeintToStringCast::Format(input, heap);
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

template<typename T>
static idx_t WriteTime(const T input, char* data) {
  int32_t picos = 0;
  dtime_t micros(input.value);
  if (micros.PRECISION < input.PRECISION) {
    const int64_t scaling = input.PRECISION / micros.PRECISION;
    picos = UnsafeNumericCast<int32_t>(input.value % scaling);
    picos *= scaling;
    micros.value /= scaling;
  } else {
    const int64_t scaling = micros.PRECISION / input.PRECISION;
    micros.value *= scaling;
  }
  int32_t time[4];
  Time::Convert(micros, time[0], time[1], time[2], time[3]);

  char micro_buffer[10] = {};
  char nano_buffer[6] = {};
  idx_t time_length = TimeToStringCast::Length(time, micro_buffer);
  idx_t nano_length = 0;
  if (picos) {
    // If there are ps, we need all the µs
    if (!time[3]) {
      TimeToStringCast::FormatMicros(time[3], micro_buffer);
    }
    time_length = 15;
    nano_length = 6;
    nano_length -=
      NumericCast<idx_t>(TimeToStringCast::FormatMicros(picos, nano_buffer));
  }
  D_ASSERT(time_length + nano_length <= TimeToStringCast::MAX_LENGTH);

  TimeToStringCast::Format(data, time_length, time, micro_buffer);
  memcpy(data + time_length, nano_buffer, nano_length);
  return time_length + nano_length;
}

template<typename T>
duckdb::string_t StringAsTime(const T input, StringHeap& heap) {
  return StringVector::WriteToHeap(
    heap.GetAllocator(), TimeToStringCast::MAX_LENGTH,
    [&](char* data) { return WriteTime(input, data); });
}

idx_t TimeToStringCast::Write(dtime_t time, char* data) {
  return WriteTime(time, data);
}

idx_t TimeToStringCast::Write(dtime_ns_t time, char* data) {
  return WriteTime(time, data);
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

  if constexpr (!T::TIMEZONED) {
    if (T::PRECISION == timestamp_ns_t::PRECISION) {
      if (const auto size = FormatCivilInstant<CIVIL_NANOS_PER_DAY>(
            data, Cast::Operation<T, timestamp_ns_t>(input).value)) {
        return size;
      }
    } else {
      if (const auto size = FormatCivilInstant<CIVIL_MICROS_PER_DAY>(
            data, Cast::Operation<T, timestamp_us_t>(input).value)) {
        return size;
      }
    }
  }
  date_t date_entry;
  dtime_t time_entry;
  int32_t picos = 0;
  if (T::PRECISION == timestamp_ns_t::PRECISION) {
    auto ns = Cast::Operation<T, timestamp_ns_t>(input);
    Timestamp::Convert(ns, date_entry, time_entry, picos);
    // Use picoseconds so we have 6 digits
    picos *= 1000;
  } else {
    auto us = Cast::Operation<T, timestamp_us_t>(input);
    Timestamp::Convert(us, date_entry, time_entry);
  }

  int32_t date[3], time[4];
  Date::Convert(date_entry, date[0], date[1], date[2]);
  Time::Convert(time_entry, time[0], time[1], time[2], time[3]);

  // format for timestamp is DATE TIME (separated by space)
  char micro_buffer[6] = {};
  char nano_buffer[6] = {};
  const idx_t date_length =
    DateToStringCast::WriteFields(date[0], date[1], date[2], data);
  idx_t time_length = TimeToStringCast::Length(time, micro_buffer);
  idx_t nano_length = 0;
  if (picos) {
    // If there are ps, we need all the µs
    if (!time[3]) {
      TimeToStringCast::FormatMicros(time[3], micro_buffer);
    }
    time_length = 15;
    nano_length = 6;
    nano_length -=
      NumericCast<idx_t>(TimeToStringCast::FormatMicros(picos, nano_buffer));
  }
  const idx_t tz_length = T::TIMEZONED ? 3 : 0;
  const idx_t length = date_length + 1 + time_length + nano_length + tz_length;
  D_ASSERT(length <= TimestampToStringCast::MAX_LENGTH);

  data += date_length;
  *data++ = ' ';
  TimeToStringCast::Format(data, time_length, time, micro_buffer);
  data += time_length;
  memcpy(data, nano_buffer, nano_length);
  data += nano_length;

  if (T::TIMEZONED) {
    *data++ = '+';
    *data++ = '0';
    *data++ = '0';
  }
  return length;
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
