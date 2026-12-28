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

#pragma once

#include <stdint.h>

#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/datetime.hpp"
#include "iresearch/common/types/timestamp.hpp"

namespace duckdb {

struct Int96 {
  uint32_t value[3];
};

timestamp_t ImpalaTimestampToTimestamp(const Int96& raw_ts);
Int96 TimestampToImpalaTimestamp(timestamp_t& ts);

timestamp_t ParquetTimestampMicrosToTimestamp(const int64_t& raw_ts);
timestamp_t ParquetTimestampMsToTimestamp(const int64_t& raw_ts);

timestamp_ns_t ParquetTimestampNsToTimestampNs(const int64_t& raw_ns);

date_t ParquetIntToDate(const int32_t& raw_date);
int64_t ParquetDayTime(int64_t raw, int64_t day);
dtime_t ParquetMsIntToTime(const int32_t& raw_millis);
dtime_t ParquetIntToTime(const int64_t& raw_micros);

dtime_ns_t ParquetIntToTimeNs(const int64_t& raw_nanos);

dtime_tz_t ParquetIntToTimeMsTZ(const int32_t& raw_millis);
dtime_tz_t ParquetIntToTimeTZ(const int64_t& raw_micros);
dtime_tz_t ParquetIntToTimeNsTZ(const int64_t& raw_nanos);

}  // namespace duckdb
