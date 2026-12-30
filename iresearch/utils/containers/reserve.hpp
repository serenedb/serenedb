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
#include <cstddef>
#include <iterator>
#include <span>

namespace irs::containers {

template<typename Container>
void ReserveMore(Container& container, size_t count) {
  const size_t size = container.size();
  const size_t capacity = container.capacity();
  if (count > capacity - size) {
    container.reserve(std::max(size + count, 2 * capacity));
  }
}

template<typename Values, typename Part>
void AppendParts(Values& all, std::span<Part> parts, Values Part::* values) {
  size_t count = 0;
  for (const auto& part : parts) {
    count += (part.*values).size();
  }
  ReserveMore(all, count);
  for (auto& part : parts) {
    auto& own = part.*values;
    all.insert(all.end(), std::make_move_iterator(own.begin()),
               std::make_move_iterator(own.end()));
  }
}

}  // namespace irs::containers
