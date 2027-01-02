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
#include <span>
#include <vector>

#include "iresearch/utils/encoding/numbers.hpp"

namespace irs::encoding {

struct IndexLevel {
  NumberKind kind = NumberKind::Runs;
  uint8_t word = 0;
  size_t offset = 0;
  size_t size = 0;
  uint64_t base = 0;
  bool clamped = false;
};

struct SharedIndex {
  std::vector<IndexLevel> levels;
  size_t size = 0;
  size_t end = 0;
};

template<typename U>
std::vector<SharedIndex> IndexesOf(PartCursor in, size_t rows);

ScratchVector<uint32_t> GroupsOf(std::span<const byte_type> part, size_t rows,
                                 const SharedIndex& index);

template<typename U>
struct GroupedValues {
  std::vector<U> usual;
  std::vector<uint32_t> rows;
  std::vector<U> others;
};

enum class Unseen : uint8_t {
  Repeated,
  Left,
};

template<typename U>
[[nodiscard]] bool GroupValues(std::span<const U> values,
                               std::span<const uint8_t> any,
                               std::span<const uint32_t> groups, size_t size,
                               Unseen unseen, GroupedValues<U>& grouped);

}  // namespace irs::encoding
