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

#include <absl/functional/function_ref.h>

#include <vector>

#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/formats/value_text.hpp"
#include "iresearch/function/scalar_function.hpp"

namespace duckdb {

struct StructDateParts {
  static void Execute(
    const Vector& input, Vector& result,
    absl::FunctionRef<void(idx_t part, Vector& values)> execute_part);
};

struct ZonedDatePart {
  static scalar_function_t Function(DatePartSpecifier part);
  static scalar_function_t LastDayFunction();
  static scalar_function_t MonthNameFunction();
  static scalar_function_t DayNameFunction();
  static function_statistics_t Statistics(DatePartSpecifier part);

  static double Extract(DatePartSpecifier part, timestamp_tz_t instant,
                        const TimestampTzZone* zone);
};

struct ZonedDateDiff {
  static scalar_function_t Function(LogicalTypeId type);
  static function_statistics_t Statistics(DatePartSpecifier part,
                                          LogicalTypeId type);
  static int64_t Count(DatePartSpecifier part, timestamp_tz_t start,
                       timestamp_tz_t end, const TimestampTzZone* zone);
};

struct ZonedDateSub {
  static scalar_function_t Function(LogicalTypeId type);
  static function_statistics_t Statistics(DatePartSpecifier part,
                                          LogicalTypeId type);
  static int64_t Count(DatePartSpecifier part, timestamp_tz_t start,
                       timestamp_tz_t end, const TimestampTzZone* zone);
};

struct ZonedTimeBucket {
  static timestamp_tz_t FixedWidth(int64_t width, timestamp_tz_t instant,
                                   timestamp_tz_t origin);
};

std::vector<DatePartSpecifier> BindDatePartStruct(
  BindScalarFunctionInput& input);

}  // namespace duckdb
