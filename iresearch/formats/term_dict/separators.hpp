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

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::term_dict {

struct Separators {
  TrackedBytes arena;
  TrackedVector<uint32_t> offsets{0};
};

inline constexpr uint32_t kNoSeparators[]{0};

struct SeparatorsView {
  const byte_type* arena = nullptr;
  std::span<const uint32_t> offsets{kNoSeparators};
};

inline SeparatorsView Slice(const Separators& separators, size_t from,
                            size_t count) noexcept {
  SDB_ASSERT(from + count < separators.offsets.size());
  return {
    .arena = separators.arena.data(),
    .offsets = std::span{separators.offsets}.subspan(from, count + 1),
  };
}

inline SeparatorsView Slice(const Separators& separators) noexcept {
  return Slice(separators, 0, separators.offsets.size() - 1);
}

inline bytes_view SeparatorAt(SeparatorsView separators, size_t i) noexcept {
  return {separators.arena + separators.offsets[i],
          separators.offsets[i + 1] - separators.offsets[i]};
}

}  // namespace irs::term_dict
