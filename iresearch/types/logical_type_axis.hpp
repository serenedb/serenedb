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

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/timestamp_base.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace duckdb {

template<LogicalTypeId ID, typename T>
using LogicalTypeEntry = irs::TypeEntry<ID, T>;

using LogicalIntegerTypes =
  irs::TypeAxis<LogicalTypeEntry<LogicalTypeId::TINYINT, int8_t>,
                LogicalTypeEntry<LogicalTypeId::SMALLINT, int16_t>,
                LogicalTypeEntry<LogicalTypeId::INTEGER, int32_t>,
                LogicalTypeEntry<LogicalTypeId::BIGINT, int64_t>,
                LogicalTypeEntry<LogicalTypeId::HUGEINT, hugeint_t>,
                LogicalTypeEntry<LogicalTypeId::UTINYINT, uint8_t>,
                LogicalTypeEntry<LogicalTypeId::USMALLINT, uint16_t>,
                LogicalTypeEntry<LogicalTypeId::UINTEGER, uint32_t>,
                LogicalTypeEntry<LogicalTypeId::UBIGINT, uint64_t>,
                LogicalTypeEntry<LogicalTypeId::UHUGEINT, uhugeint_t>>;

using LogicalNumericTypes =
  LogicalIntegerTypes::With<LogicalTypeEntry<LogicalTypeId::FLOAT, float>,
                            LogicalTypeEntry<LogicalTypeId::DOUBLE, double>>;

using LogicalNumericAndBoolTypes =
  LogicalNumericTypes::With<LogicalTypeEntry<LogicalTypeId::BOOLEAN, bool>>;

using LogicalTemporalTypes = irs::TypeAxis<
  LogicalTypeEntry<LogicalTypeId::DATE, date_t>,
  LogicalTypeEntry<LogicalTypeId::TIME, dtime_t>,
  LogicalTypeEntry<LogicalTypeId::TIME_NS, dtime_ns_t>,
  LogicalTypeEntry<LogicalTypeId::TIME_TZ, dtime_tz_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP, timestamp_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_TZ, timestamp_tz_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_NS, timestamp_ns_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_TZ_NS, timestamp_tz_ns_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_MS, timestamp_ms_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_SEC, timestamp_sec_t>,
  LogicalTypeEntry<LogicalTypeId::INTERVAL, interval_t>>;

//! TIMESTAMP and its other precisions, without a time zone
using LogicalLocalTimestampTypes = irs::TypeAxis<
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP, timestamp_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_NS, timestamp_ns_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_MS, timestamp_ms_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_SEC, timestamp_sec_t>>;

using LogicalLocalTimeTypes =
  irs::TypeAxis<LogicalTypeEntry<LogicalTypeId::TIME, dtime_t>,
                LogicalTypeEntry<LogicalTypeId::TIME_NS, dtime_ns_t>>;

using LogicalInstantTypes = irs::TypeAxis<
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_TZ, timestamp_tz_t>,
  LogicalTypeEntry<LogicalTypeId::TIMESTAMP_TZ_NS, timestamp_tz_ns_t>>;

using LogicalFixedWidthTypes =
  LogicalNumericAndBoolTypes::Join<LogicalTemporalTypes>;

}  // namespace duckdb
