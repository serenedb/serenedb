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

#include <cstddef>

namespace irs::encoding {

constexpr size_t OddStep(size_t size, size_t picks) noexcept {
  return size <= picks ? 1 : size / picks | 1;
}

constexpr size_t ScatteredAt(size_t i, size_t step) noexcept {
  constexpr size_t kScatter = 2654435761;
  return i * step + i * kScatter % step;
}

}  // namespace irs::encoding
