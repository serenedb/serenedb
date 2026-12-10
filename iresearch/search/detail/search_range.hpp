////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <concepts>

#include "iresearch/utils/tracked.hpp"

namespace irs {

enum class BoundType {
  Unbounded,
  Inclusive,
  Exclusive,
};

template<typename T>
struct SearchRange {
  SearchRange() = default;

  explicit SearchRange(TrackedAllocator<> alloc)
    requires std::same_as<T, TrackedBstring>
    : min{TrackedAllocator<byte_type>{alloc}},
      max{TrackedAllocator<byte_type>{alloc}} {}

  T min{};
  T max{};
  BoundType min_type = BoundType::Unbounded;
  BoundType max_type = BoundType::Unbounded;

  bool operator==(const SearchRange& rhs) const noexcept = default;
};

}  // namespace irs
