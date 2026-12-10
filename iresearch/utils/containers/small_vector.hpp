////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <boost/container/small_vector.hpp>
#include <cstddef>
#include <memory>

#include "iresearch/utils/tracked.hpp"

namespace irs::containers {

template<typename T, size_t N, typename A = std::allocator<T>>
using SmallVector = boost::container::small_vector<T, N, A>;

template<typename T, size_t N>
using TrackedSmallVector = SmallVector<T, N, TrackedAllocator<T>>;

// We cannot use absl::InlinedVector while they don't fix this issue:
// absl::InlinedVector::data() contains branch
// https://github.com/abseil/abseil-cpp/issues/1165

}  // namespace irs::containers
namespace absl::hash_internal {

// boost::container or absl::hash_internal required because this class in
// boost::container

template<typename H, typename T, size_t N, typename A>
H AbslHashValue(H h, const irs::containers::SmallVector<T, N, A>& a) {
  return H::combine_contiguous(std::move(h), a.data(), a.size());
}

}  // namespace absl::hash_internal
