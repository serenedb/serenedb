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

#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/function/scalar_function.hpp"

namespace duckdb {

enum class DayLength : uint8_t {
  Fixed,
  ByClock,
};

inline bool KeepsOrder(const interval_t& shift, DayLength day) {
  return shift.months == 0 && (shift.days == 0 || day == DayLength::Fixed);
}

inline void CheckOrderUnderShift(BindScalarFunctionInput& input, idx_t interval,
                                 DayLength day) {
  const auto shift = input.TryGetConstant(interval);
  if (!shift || shift->IsNull() ||
      !KeepsOrder(IntervalValue::Get(*shift), day)) {
    input.GetBoundFunction().DropArgProperties();
  }
}

}  // namespace duckdb
