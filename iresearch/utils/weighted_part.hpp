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
#include <memory>
#include <utility>

namespace irs {

template<typename T>
struct WeightedPart {
  static void Merge(WeightedPart& into, WeightedPart& from) {
    if (into.weight <= from.weight) {
      std::swap(into, from);
    }
    into.value->Combine(*from.value);
    into.weight += from.weight;
  }

  std::unique_ptr<T> value;
  size_t weight = 1;
};

}  // namespace irs
