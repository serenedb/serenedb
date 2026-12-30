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
#include <cstdint>

namespace irs::containers {

//! A finished hash that is the whole key
struct HashKey {
  uint64_t hash;

  bool operator==(const HashKey&) const = default;
};

struct KeptHash {
  using is_transparent = void;

  size_t operator()(const auto& key) const {
    if constexpr (requires { key.Hash(); }) {
      return key.Hash();
    } else {
      return key.hash;
    }
  }
};

}  // namespace irs::containers
