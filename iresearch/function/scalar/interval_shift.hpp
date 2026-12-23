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
#include "iresearch/function/arg_properties.hpp"
#include "iresearch/function/scalar_function.hpp"

namespace duckdb {

enum class DayLength : uint8_t {
	Fixed,
	ByClock,
};

inline void SetOrderUnderShift(BindScalarFunctionInput &input, idx_t shifted, idx_t interval, DayLength day,
                               ArgProperties order) {
	const auto constant = input.TryGetConstant(interval);
	if (!constant || constant->IsNull()) {
		return;
	}
	const auto shift = IntervalValue::Get(*constant);
	if (shift.months == 0 && (shift.days == 0 || day == DayLength::Fixed)) {
		input.GetBoundFunction().SetArgProperties(shifted, order);
	}
}

} // namespace duckdb
