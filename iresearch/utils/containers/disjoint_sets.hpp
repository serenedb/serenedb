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
#include <cstdint>

#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::containers {

class DisjointSets {
 public:
  void Reset(uint32_t count) {
    _parents.resize(count);
    absl::c_iota(_parents, 0U);
  }

  uint32_t Find(uint32_t member) noexcept {
    while (_parents[member] != member) {
      _parents[member] = _parents[_parents[member]];
      member = _parents[member];
    }
    return member;
  }

  void Unite(uint32_t left, uint32_t right) noexcept {
    left = Find(left);
    right = Find(right);
    _parents[std::max(left, right)] = std::min(left, right);
  }

 private:
  ScratchVector<uint32_t> _parents;
};

}  // namespace irs::containers
