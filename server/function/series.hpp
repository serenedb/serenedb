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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/scalar/timestamptz/scalar_fast.hpp"

namespace duckdb {

struct Series {
  static Series Of(int64_t start, int64_t end, int64_t step, bool inclusive) {
    Series result{.start = start, .step = step};
    const auto [least, most] =
      step < 0 ? std::pair{end, start} : std::pair{start, end};
    if (step == 0 || most < least || (most == least && !inclusive)) {
      return result;
    }
    const auto distance =
      static_cast<uint64_t>(most) - static_cast<uint64_t>(least);
    const auto width =
      step < 0 ? -static_cast<uint64_t>(step) : static_cast<uint64_t>(step);
    const auto steps = (distance - (inclusive ? 0 : 1)) / width;
    result.count = std::max(steps, steps + 1);
    return result;
  }

  int64_t At(idx_t index) const {
    return static_cast<int64_t>(static_cast<uint64_t>(start) +
                                static_cast<uint64_t>(step) * index);
  }

  void Write(idx_t from, idx_t size, int64_t* values) const {
    const auto width = static_cast<uint64_t>(step);
    auto value = static_cast<uint64_t>(At(from));
    for (idx_t i = 0; i < size; ++i) {
      values[i] = static_cast<int64_t>(value);
      value += width;
    }
  }

  int64_t start = 0;
  int64_t step = 0;
  idx_t count = 0;
};

class TimestampStep {
 public:
  using Type = timestamp_t;

  struct Zone {
    explicit Zone(ClientContext&) {}
  };

  explicit TimestampStep(const Zone*) {}

  static bool TryMicros(const interval_t& step, int64_t& micros) {
    return step.months == 0 && Interval::TryGetMicro(step, micros);
  }

  timestamp_t operator()(timestamp_t value, const interval_t& step) const {
    return Interval::Add(value, step);
  }
};

class ZonedStep {
 public:
  using Type = timestamp_tz_t;
  using Zone = ICUDateFunc::BindData;

  explicit ZonedStep(const Zone* zone)
    : _lut{ICUScalarFast::Usable(*zone) ? zone->lut.get() : nullptr},
      _calendar{*zone->calendar, zone->cal_setting} {}

  static bool TryMicros(const interval_t& step, int64_t& micros) {
    micros = step.micros;
    return step.months == 0 && step.days == 0;
  }

  timestamp_tz_t operator()(timestamp_tz_t value, const interval_t& step) {
    int64_t result = 0;
    if (_lut && ICUScalarFast::TryAddInterval(*_lut, value, step, result)) {
      return timestamp_tz_t(result);
    }
    return ICUDateFunc::Add(_calendar, value, step);
  }

 private:
  const ZoneLUT* _lut;
  TZCalendar _calendar;
};

inline constexpr interval_t NO_STEP{0, 0, 0};

template<typename T>
struct SeriesEnd {
  SeriesEnd(T end, const interval_t& step, bool inclusive)
    : end{end}, forward{step > NO_STEP}, inclusive{inclusive} {}

  bool Reached(T value) const {
    return value == end ? !inclusive : (value > end) == forward;
  }

  T end;
  bool forward;
  bool inclusive;
};

template<typename STEP>
std::optional<Series> TryEvenSeries(typename STEP::Type start,
                                    typename STEP::Type end,
                                    const interval_t& step, bool inclusive) {
  int64_t micros = 0;
  if (!start.IsFinite() || !end.IsFinite() || !STEP::TryMicros(step, micros) ||
      micros == 0) {
    return std::nullopt;
  }
  return Series::Of(start.value, end.value, micros, inclusive);
}

template<typename STEP>
void CheckSeriesEnds(STEP& add, typename STEP::Type value,
                     const SeriesEnd<typename STEP::Type>& end,
                     const interval_t& step, ExpressionState& state) {
  constexpr uint64_t STEPS_PER_CHECK = 1024;
  for (uint64_t length = 0; !end.Reached(value);) {
    value = add(value, step);
    if (++length % STEPS_PER_CHECK != 0) {
      continue;
    }
    if (!end.Reached(value) && add(value, step) == value) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("a step of ", Interval::ToString(step),
                " does not advance the range from ",
                Timestamp::ToString(timestamp_t(value)),
                std::is_same_v<typename STEP::Type, timestamp_tz_t> ? "+00"
                                                                    : ""));
    }
    if (length > std::numeric_limits<uint32_t>::max()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
        ERR_MSG("Lists larger than 2^32 elements are not supported"));
    }
    state.InterruptCheck();
  }
}

}  // namespace duckdb
