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

#include <cstdlib>

#include "iresearch/types/date.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/vector/executor/scalar.hpp"
#include "server/function/scalar/date/civil_days.hpp"
#include "server/function/scalar/date/civil_rows.hpp"
#include "server/function/scalar/date/four_digit_years.hpp"

namespace duckdb {

class AddIntervalBatch : public FourDigitYears {
 public:
  AddIntervalBatch(interval_t interval, int32_t sign) {
    int64_t days;
    fits = std::abs(int64_t(interval.months)) <
             irs::civil::kMonthsOfFourDigitYears &&
           !__builtin_mul_overflow(int64_t(interval.days),
                                   Interval::MICROS_PER_DAY, &days) &&
           !__builtin_add_overflow(days, interval.micros, &micros) &&
           micros >= -MAX_MICROS && micros <= MAX_MICROS;
    if (fits) {
      months = sign * interval.months;
      micros *= sign;
    }
  }

  bool operator()(const timestamp_t* input, idx_t count,
                  timestamp_t* result) const {
    if (!fits || !irs::civil::AreFourDigitYears(&input->value, count)) {
      return false;
    }
    if (months == 0) {
      for (idx_t row = 0; row < count; row++) {
        result[row].value = input[row].value + micros;
      }
      return irs::civil::AreFourDigitYears(&result->value, count);
    }
    irs::civil::Words days;
    irs::civil::SplitDays(&input->value, count, days.data());
    irs::civil::Words shifted;
    if (!Shift(days.data(), count, shifted.data())) {
      return false;
    }
    for (idx_t row = 0; row < count; row++) {
      const auto moved = static_cast<int32_t>(shifted[row] - days[row]);
      result[row].value =
        input[row].value + moved * Interval::MICROS_PER_DAY + micros;
    }
    return irs::civil::AreFourDigitYears(&result->value, count);
  }

  bool operator()(const date_t* input, idx_t count, timestamp_t* result) const {
    irs::civil::Words days;
    if (!fits || !irs::civil::LoadDays(&input->days, count, days.data())) {
      return false;
    }
    irs::civil::Words shifted;
    if (months != 0 && !Shift(days.data(), count, shifted.data())) {
      return false;
    }
    const auto& moved = months == 0 ? days : shifted;
    for (idx_t row = 0; row < count; row++) {
      const auto day = static_cast<int32_t>(moved[row] - irs::civil::kEpochDay);
      result[row].value = day * Interval::MICROS_PER_DAY + micros;
    }
    return irs::civil::AreFourDigitYears(&result->value, count);
  }

 private:
  static_assert(ScalarExecutor::BATCH_SIZE <= irs::civil::kMaxRows);

  static constexpr int64_t MAX_MICROS = int64_t(1) << 60;

  bool Shift(const uint32_t* IRS_RESTRICT days, idx_t count,
             uint32_t* IRS_RESTRICT shifted) const {
    bool covered = true;
    for (idx_t row = 0; row < count; row++) {
      const auto moved = irs::civil::ShiftMonths(days[row], months);
      covered &= moved.month < irs::civil::kMonthsOfFourDigitYears;
      shifted[row] = moved.day;
    }
    return covered;
  }

  int32_t months = 0;
  int64_t micros = 0;
  bool fits = false;
};

}  // namespace duckdb
