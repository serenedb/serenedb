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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <functional>

namespace irs::containers {

//! Leaves the first of equal neighbours
template<typename Container, typename Equal = std::equal_to<>>
void Unique(Container& container, Equal equal = {}) {
  const auto repeated = std::ranges::unique(container, equal);
  container.erase(repeated.begin(), repeated.end());
}

template<typename Container, typename Less = std::less<>,
         typename Equal = std::equal_to<>>
void SortUnique(Container& container, Less less = {}, Equal equal = {}) {
  absl::c_sort(container, less);
  Unique(container, equal);
}

}  // namespace irs::containers
