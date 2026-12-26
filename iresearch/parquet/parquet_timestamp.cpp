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

#include "iresearch/parquet/parquet_timestamp.hpp"

#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/time.hpp"
#include "iresearch/common/types/timestamp.hpp"

namespace duckdb {

// surely they are joking
static constexpr int64_t JULIAN_TO_UNIX_EPOCH_DAYS = 2440588LL;
static constexpr int64_t MILLISECONDS_PER_DAY = 86400000LL;
static constexpr int64_t MICROSECONDS_PER_DAY = MILLISECONDS_PER_DAY * 1000LL;
static constexpr int64_t NANOSECONDS_PER_MICRO = 1000LL;

static inline int64_t ImpalaTimestampToDays(const Int96& impala_timestamp) {
  return impala_timestamp.value[2] - JULIAN_TO_UNIX_EPOCH_DAYS;
}

static int64_t ImpalaTimestampToMicroseconds(const Int96& impala_timestamp) {
  int64_t days_since_epoch = ImpalaTimestampToDays(impala_timestamp);
  auto nanoseconds = Load<int64_t>(const_data_ptr_cast(impala_timestamp.value));
  auto microseconds = nanoseconds / NANOSECONDS_PER_MICRO;
  return days_since_epoch * MICROSECONDS_PER_DAY + microseconds;
}

timestamp_t ImpalaTimestampToTimestamp(const Int96& raw_ts) {
  auto impala_us = ImpalaTimestampToMicroseconds(raw_ts);
  return Timestamp::FromEpochMicroSeconds(impala_us);
}

Int96 TimestampToImpalaTimestamp(timestamp_t& ts) {
  int32_t hour, min, sec, micros;
  Time::Convert(Timestamp::GetTime(ts), hour, min, sec, micros);
  uint64_t micros_since_midnight = hour * Interval::MICROS_PER_HOUR +
                                   min * Interval::MICROS_PER_MINUTE +
                                   sec * Interval::MICROS_PER_SEC + micros;
  auto days_since_epoch =
    Date::Epoch(Timestamp::GetDate(ts)) / int64_t(24 * 60 * 60);
  // first two uint32 in Int96 are nanoseconds since midnights
  // last uint32 is number of days since year 4713 BC ("Julian date")
  Int96 impala_ts;
  Store<uint64_t>(micros_since_midnight * NANOSECONDS_PER_MICRO,
                  data_ptr_cast(impala_ts.value));
  impala_ts.value[2] = days_since_epoch + JULIAN_TO_UNIX_EPOCH_DAYS;
  return impala_ts;
}

timestamp_t ParquetTimestampMicrosToTimestamp(const int64_t& raw_ts) {
  return Timestamp::FromEpochMicroSeconds(raw_ts);
}

timestamp_t ParquetTimestampMsToTimestamp(const int64_t& raw_ts) {
  return Timestamp::FromEpochMsPossiblyInfinite(raw_ts);
}

timestamp_ns_t ParquetTimestampNsToTimestampNs(const int64_t& raw_ns) {
  timestamp_ns_t result;
  result.value = raw_ns;
  return result;
}

date_t ParquetIntToDate(const int32_t& raw_date) { return date_t(raw_date); }

template<typename T>
static T ParquetWrapTime(const T& raw, const T day) {
  // Special case 24:00:00
  if (raw == day) {
    return raw;
  }
  const auto modulus = raw % day;
  return modulus + (modulus < 0) * day;
}

int64_t ParquetDayTime(int64_t raw, int64_t day) {
  return Time::CheckInDay(raw, day, "Parquet");
}

dtime_t ParquetMsIntToTime(const int32_t& raw_millis) {
  return Time::FromTimeMs(ParquetDayTime(raw_millis, MILLISECONDS_PER_DAY));
}

dtime_t ParquetIntToTime(const int64_t& raw_micros) {
  return dtime_t(ParquetDayTime(raw_micros, Interval::MICROS_PER_DAY));
}

dtime_ns_t ParquetIntToTimeNs(const int64_t& raw_nanos) {
  return dtime_ns_t(ParquetDayTime(raw_nanos, Interval::NANOS_PER_DAY));
}

dtime_tz_t ParquetIntToTimeMsTZ(const int32_t& raw_millis) {
  const int32_t MSECS_PER_DAY =
    Interval::MSECS_PER_SEC * Interval::SECS_PER_DAY;
  const auto millis = ParquetWrapTime(raw_millis, MSECS_PER_DAY);
  return dtime_tz_t(Time::FromTimeMs(millis), 0);
}

dtime_tz_t ParquetIntToTimeTZ(const int64_t& raw_micros) {
  const auto micros = ParquetWrapTime(raw_micros, Interval::MICROS_PER_DAY);
  return dtime_tz_t(dtime_t(micros), 0);
}

dtime_tz_t ParquetIntToTimeNsTZ(const int64_t& raw_nanos) {
  const auto nanos = ParquetWrapTime(raw_nanos, Interval::NANOS_PER_DAY);
  return dtime_tz_t(Time::FromTimeNs(nanos), 0);
}

}  // namespace duckdb
