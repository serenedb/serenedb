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

#include <utility>

#include "iresearch/utils/containers/equal_for.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

template<
  typename K, typename V,
  typename Hash =
    typename absl::container_internal::FlatHashMapPolicy<K, V>::DefaultHash,
  typename Eq = containers::EqualFor<
    Hash,
    typename absl::container_internal::FlatHashMapPolicy<K, V>::DefaultEq>>
using TrackedFlatHashMap =
  containers::FlatHashMap<K, V, Hash, Eq,
                          TrackedAllocator<std::pair<const K, V>>>;

template<
  typename T,
  typename Hash =
    typename absl::container_internal::FlatHashSetPolicy<T>::DefaultHash,
  typename Eq = containers::EqualFor<
    Hash, typename absl::container_internal::FlatHashSetPolicy<T>::DefaultEq>>
using TrackedFlatHashSet =
  containers::FlatHashSet<T, Hash, Eq, TrackedAllocator<T>>;

template<
  typename K, typename V,
  typename Hash =
    typename absl::container_internal::NodeHashMapPolicy<K, V>::DefaultHash,
  typename Eq = containers::EqualFor<
    Hash,
    typename absl::container_internal::NodeHashMapPolicy<K, V>::DefaultEq>>
using TrackedNodeHashMap =
  containers::NodeHashMap<K, V, Hash, Eq,
                          TrackedAllocator<std::pair<const K, V>>>;

}  // namespace irs
