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

#include <absl/hash/hash.h>
#include <absl/hash/stable_hash.h>

#include <cstddef>

#include "iresearch/utils/shared.hpp"

namespace irs::containers {

template<typename T>
IRS_FORCE_INLINE inline size_t TableHash(const T& value) noexcept {
  return absl::hash_internal::HashWithSeed{}.hash(absl::Hash<T>{}, value,
                                                  absl::stable_hash::kKeys[0]);
}

}  // namespace irs::containers
