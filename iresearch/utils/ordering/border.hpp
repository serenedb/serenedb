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
#include <cstdint>

namespace irs::ordering {

template<typename Item>
struct Border {
  Item item;
  size_t input;
  size_t row;
};

constexpr size_t ScatteredRow(size_t input, size_t rows) {
  return (input * uint64_t{0x9E3779B97F4A7C15} >> 32) * rows >> 32;
}

template<typename Less>
auto BorderOrder(Less less) {
  return
    [less]<typename Item>(const Border<Item>& lhs, const Border<Item>& rhs) {
      if (less(lhs.item, rhs.item)) {
        return true;
      }
      if (less(rhs.item, lhs.item)) {
        return false;
      }
      return lhs.input != rhs.input ? lhs.input < rhs.input : lhs.row < rhs.row;
    };
}

}  // namespace irs::ordering
