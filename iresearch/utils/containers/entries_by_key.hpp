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

#include <concepts>

#include "iresearch/utils/memory/tracked.hpp"

namespace irs::containers {

//! The entries of a hash table for text, files and plans, which must not depend
//! on where the table keeps them
template<typename Table>
auto EntriesByKey(Table& table) {
  TrackedVector<decltype(&*table.begin())> entries;
  entries.reserve(table.size());
  for (auto& entry : table) {
    entries.push_back(&entry);
  }
  absl::c_sort(entries, [](const auto* lhs, const auto* rhs) {
    if constexpr (std::same_as<typename Table::key_type,
                               typename Table::value_type>) {
      return *lhs < *rhs;
    } else {
      return lhs->first < rhs->first;
    }
  });
  return entries;
}

}  // namespace irs::containers
