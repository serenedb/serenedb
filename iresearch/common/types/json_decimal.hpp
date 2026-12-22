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

#include <cstring>

#include "iresearch/common/number_text.hpp"
#include "iresearch/common/operator/decimal_cast_operators.hpp"
#include "iresearch/function/cast/default_casts.hpp"

namespace duckdb {

static constexpr uint8_t JSON_DECIMAL_MAX_WIDTH = 15;

template <typename T>
inline char *WriteJsonDecimal(T value, uint8_t width, uint8_t scale, char *out) {
	const int64_t fixed_min = scale > 4 ? int64_t(NumberText::POW10[scale - 4]) : 0;
	if (value != 0 && value > -fixed_min && value < fixed_min) {
		double real;
		CastParameters parameters;
		TryCastFromDecimal::Operation<T, double>(value, real, parameters, width, scale);
		return NumberText::WriteFloat<NumberText::Json>(real, out);
	}
	char *end = NumberText::WriteDecimalWith<NumberText::Default>(value, scale, out);
	if (scale == 0) {
		memcpy(end, ".0", 2);
		return end + 2;
	}
	while (end[-1] == '0' && end[-2] != '.') {
		end--;
	}
	return end;
}

} // namespace duckdb
