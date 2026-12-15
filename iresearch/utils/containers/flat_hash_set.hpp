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

#include <absl/container/flat_hash_set.h>

#include "iresearch/utils/tracked.hpp"

namespace irs::containers {
namespace detail {

template<typename T>
char IsCompleteHelper(char (*)[sizeof(T)]);

template<typename T>
int IsCompleteHelper(...);

template<size_t Sizeof, typename T>
constexpr bool SetSizeofChecker() noexcept {
  if constexpr (sizeof(IsCompleteHelper<T>(nullptr)) == sizeof(char)) {
    static_assert(sizeof(T) <= Sizeof,
                  "For large T better to use NodeHashSet. "
                  "If you really sure what do you do,"
                  " please use absl::flat_hash_set directly.");
  }
  return true;
}

}  // namespace detail

template<typename T,
         typename Hash =
           typename absl::container_internal::FlatHashSetPolicy<T>::DefaultHash,
         typename Eq =
           typename absl::container_internal::FlatHashSetPolicy<T>::DefaultEq,
         typename Allocator =
           typename absl::container_internal::FlatHashSetPolicy<T>::DefaultAlloc
#if !defined(ABSL_HAVE_ADDRESS_SANITIZER) && \
  !defined(ABSL_HAVE_MEMORY_SANITIZER)
         ,  // TODO(mbkkt) After additional benchmarks change Sizeof
         typename = std::enable_if_t<detail::SetSizeofChecker<32, T>()>
#endif
         >
using FlatHashSet = absl::flat_hash_set<T, Hash, Eq, Allocator>;

template<typename T, typename Hash = typename FlatHashSet<T>::hasher,
         typename Eq = typename FlatHashSet<T, Hash>::key_equal>
using TrackedFlatHashSet = FlatHashSet<T, Hash, Eq, TrackedAllocator<T>>;

}  // namespace irs::containers
