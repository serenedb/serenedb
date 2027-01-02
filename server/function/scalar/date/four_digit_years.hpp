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
#include "iresearch/types/timestamp.hpp"
#include "server/function/scalar/date/civil_days.hpp"

namespace duckdb {

struct FourDigitYears {
  static bool Covers(date_t value) {
    return irs::civil::IsDayOfFourDigitYear(value.days);
  }

  template<bool TIMEZONED>
  static bool Covers(
    timestamp_base_t<Interval::MICROS_PER_SEC, TIMEZONED> value) {
    return irs::civil::IsFourDigitYear(value.value);
  }

  template<typename T>
  static bool Covers(T first, T second) {
    const bool covers_first = Covers(first);
    const bool covers_second = Covers(second);
    return covers_first && covers_second;
  }
};

}  // namespace duckdb
