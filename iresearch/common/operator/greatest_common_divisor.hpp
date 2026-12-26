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

#include <numeric>
#include <utility>

#include "iresearch/common/operator/abs.hpp"
#include "iresearch/common/types/hugeint.hpp"

namespace duckdb {

inline hugeint_t GreatestCommonDivisor(hugeint_t left, hugeint_t right) {
  while (!left.FitsInt64() || !right.FitsInt64()) {
    if (right == 0) {
      return TryAbsOperator::Operation<hugeint_t, hugeint_t>(left);
    }
    left = std::exchange(right, left % right);
  }
  const auto magnitude = [](const hugeint_t& value) {
    return value.upper < 0 ? 0 - value.lower : value.lower;
  };
  return hugeint_t(0, std::gcd(magnitude(left), magnitude(right)));
}

}  // namespace duckdb
