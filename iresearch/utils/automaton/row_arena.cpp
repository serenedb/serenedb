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

#include "iresearch/utils/automaton/row_arena.hpp"

#include <algorithm>

namespace irs {

std::byte* RowArena::Allocate(size_t bytes) {
  if (_used + bytes > _capacity) {
    _capacity = std::max(
      _chunks.empty() ? kFirstChunkBytes : std::min(_capacity * 2, kChunkBytes),
      bytes);
    _chunks.emplace_back(
      std::make_unique_for_overwrite<std::byte[]>(_capacity));
    _used = 0;
    _memory += _capacity;
  }
  auto* memory = _chunks.back().get() + _used;
  _used += bytes;
  _size += bytes;
  return memory;
}

}  // namespace irs
