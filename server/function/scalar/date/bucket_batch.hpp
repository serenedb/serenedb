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

#include <array>
#include <optional>

#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/vector/executor/scalar.hpp"
#include "server/function/scalar/date/bucket_rows.hpp"
#include "server/function/scalar/date/four_digit_years.hpp"

namespace duckdb {

class BucketStartBatch : public FourDigitYears {
 public:
  explicit BucketStartBatch(const std::optional<DateTruncUnit>& unit) {
    if (!unit) {
      return;
    }
    const auto buckets = unit->InMicros();
    const auto origin = DateTrunc::FloorMod(buckets.anchor, buckets.width);
    if (buckets.unit == DateTruncUnit::Unit::MICROS) {
      width = buckets.width;
      anchor = origin;
    } else if (irs::buckets::MonthBuckets::Covers(buckets.width, origin)) {
      months.emplace(buckets.width, origin);
    }
  }

  template<bool TIMEZONED>
  bool operator()(
    const timestamp_base_t<Interval::MICROS_PER_SEC, TIMEZONED>* input,
    idx_t count,
    timestamp_base_t<Interval::MICROS_PER_SEC, TIMEZONED>* starts) const {
    return Starts(&input->value, count, &starts->value);
  }

  bool operator()(const dtime_t* input, idx_t count, dtime_t* starts) const {
    std::array<int64_t, irs::buckets::kMaxRows> days;
    if (months || !Starts(&input->value, count, &starts->value) ||
        !irs::buckets::BucketStarts(&starts->value, count, DAY, 0,
                                    days.data())) {
      return false;
    }
    for (idx_t row = 0; row < count; row++) {
      starts[row].value -= days[row];
    }
    return true;
  }

  bool operator()(const date_t* input, idx_t count, date_t* starts) const {
    if (months) {
      return months->Starts(&input->days, count, &starts->days);
    }
    if (width == 0) {
      return false;
    }
    const bool every_midnight = DAY % width == 0 && anchor == 0;
    if (!every_midnight && (width % DAY != 0 || anchor % DAY != 0)) {
      return false;
    }
    return irs::buckets::DayStarts(&input->days, count,
                                   every_midnight ? 1 : width / DAY,
                                   anchor / DAY, &starts->days);
  }

  bool operator()(const date_t* input, idx_t count, timestamp_t* starts) const {
    std::array<date_t, irs::buckets::kMaxRows> days;
    if (!(*this)(input, count, days.data())) {
      return false;
    }
    for (idx_t row = 0; row < count; row++) {
      starts[row].value = days[row].days * DAY;
    }
    return true;
  }

 private:
  static_assert(ScalarExecutor::BATCH_SIZE <= irs::buckets::kMaxRows);

  static constexpr int64_t DAY = Interval::MICROS_PER_DAY;

  bool Starts(const int64_t* input, idx_t count, int64_t* starts) const {
    return months ? months->Starts(input, count, starts)
                  : width != 0 && irs::buckets::BucketStarts(
                                    input, count, width, anchor, starts);
  }

  std::optional<irs::buckets::MonthBuckets> months;
  int64_t width = 0;
  int64_t anchor = 0;
};

struct BucketNumberBatch {
  int64_t width;
  int64_t anchor;

  template<typename INPUT>
  bool operator()(const INPUT* input, idx_t count, int64_t* numbers) const {
    static constexpr int64_t SCALE =
      INPUT::PRECISION / Interval::MICROS_PER_SEC;
    int64_t scaled_width = 0;
    int64_t scaled_anchor = 0;
    return TryMultiplyOperator::Operation(width, SCALE, scaled_width) &&
           TryMultiplyOperator::Operation(anchor, SCALE, scaled_anchor) &&
           irs::buckets::BucketNumbers(&input->value, count, scaled_width,
                                       scaled_anchor, numbers);
  }
};

class MonthNumberBatch {
 public:
  MonthNumberBatch(int64_t width, int64_t anchor) {
    if (irs::buckets::MonthBuckets::Covers(width, anchor)) {
      months.emplace(width, anchor);
    }
  }

  template<bool TIMEZONED>
  bool operator()(
    const timestamp_base_t<Interval::MICROS_PER_SEC, TIMEZONED>* input,
    idx_t count, int64_t* numbers) const {
    return months && months->Numbers(&input->value, count, numbers);
  }

 private:
  std::optional<irs::buckets::MonthBuckets> months;
};

}  // namespace duckdb
