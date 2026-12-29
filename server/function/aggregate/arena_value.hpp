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

#include <bit>
#include <cstring>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {

//! Keeps the string of an aggregate state in the arena, in the buffer of an
//! earlier string where that is large enough
class ArenaString {
 public:
  string_t Keep(ArenaAllocator& allocator, const string_t& input) {
    if (input.IsInlined()) {
      return input;
    }
    const idx_t size = input.GetSize();
    if (!buffer || buffer->capacity < size) {
      const auto capacity = std::bit_ceil(size);
      buffer = reinterpret_cast<Buffer*>(
        allocator.AllocateAligned(sizeof(Buffer) + capacity));
      buffer->capacity = capacity;
    }
    auto* data = reinterpret_cast<char*>(buffer + 1);
    std::memcpy(data, input.GetPointer(), size);
    string_t result = input;
    result.SetPointer(data);
    return result;
  }

 private:
  struct Buffer {
    idx_t capacity;
  };

  Buffer* buffer = nullptr;
};

template<typename T>
struct ArenaValue {
  T value;

  void Assign(ArenaAllocator& allocator, const T& val) { value = val; }
};

template<>
struct ArenaValue<string_t> {
  string_t value;
  ArenaString buffer;

  void Assign(ArenaAllocator& allocator, const string_t& val) {
    value = buffer.Keep(allocator, val);
  }
};

}  // namespace duckdb
