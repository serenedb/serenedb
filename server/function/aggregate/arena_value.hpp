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
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

//! Keeps the string of an aggregate state in the arena, in the buffer of an
//! earlier string where that is large enough
class ArenaString {
 public:
  string_t Keep(ArenaAllocator& allocator, const string_t& input) {
    if (input.IsInlined()) {
      return input;
    }
    const uint64_t size = input.GetSize();
    auto* data = Reserve(allocator, size);
    std::memcpy(data, input.GetPointer(), size);
    string_t result = input;
    result.SetPointer(data);
    return result;
  }

  //! A string of that many bytes to write, which are in the buffer
  string_t Room(ArenaAllocator& allocator, uint32_t size) {
    string_t result{size};
    if (!result.IsInlined()) {
      result.SetPointer(Reserve(allocator, size));
    }
    return result;
  }

 private:
  static constexpr int kAddressBits = 56;

  char* Reserve(ArenaAllocator& allocator, uint64_t size) {
    if (uint64_t{1} << (_buffer >> kAddressBits) < size) {
      const uint64_t shift = std::bit_width(size - 1);
      _buffer =
        cast_pointer_to_uint64(allocator.Allocate(uint64_t{1} << shift)) |
        shift << kAddressBits;
    }
    return cast_uint64_to_pointer<char>(_buffer &
                                        ((uint64_t{1} << kAddressBits) - 1));
  }

  //! The address of the buffer and, in the highest byte, which addresses leave
  //! free, the power of two that is the buffer's size
  uint64_t _buffer = 0;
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
