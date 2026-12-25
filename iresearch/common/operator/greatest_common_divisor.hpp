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

#include "iresearch/common/limits.hpp"
#include "iresearch/common/operator/abs.hpp"
#include "iresearch/common/types/hugeint.hpp"

#include <utility>

namespace duckdb {

inline hugeint_t GreatestCommonDivisor(hugeint_t left, hugeint_t right) {
	constexpr auto min = NumericLimits<hugeint_t>::Minimum();
	const bool modulo_overflows = (left == min && right == -1) || (left == -1 && right == min);
	if (modulo_overflows) {
		return 1;
	}
	while (right != 0) {
		left = std::exchange(right, left % right);
	}
	return TryAbsOperator::Operation<hugeint_t, hugeint_t>(left);
}

} // namespace duckdb
