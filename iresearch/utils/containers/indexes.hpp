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
#include <ranges>
#include <vector>

namespace irs {

//! The numbers from 0 to count - 1, such as the indexes of all columns
template<typename Index, template<typename...> typename Container = std::vector>
Container<Index> Indexes(size_t count) {
  return {
    std::from_range,
    std::views::iota(size_t{0}, count) |
      std::views::transform([](size_t i) { return Index(i); }),
  };
}

}  // namespace irs
