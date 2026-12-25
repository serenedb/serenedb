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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <new>
#include <span>
#include <type_traits>

#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/quantile/key.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::quantile {

template<typename T, typename Digest>
class Collector final {
 public:
  using Value = T;

  static constexpr uint32_t kExact = 512;

  bool Empty() const noexcept { return _size == 0 && !_digest; }

  IRS_FORCE_INLINE void Add(T value, duckdb::ArenaAllocator& arena) {
    if (_size == _capacity) [[unlikely]] {
      MakeRoom(1, arena);
    }
    _values[_size++] = value;
  }

  void Add(std::span<const T> values, duckdb::ArenaAllocator& arena) {
    while (!values.empty()) {
      if (_digest && _size == 0 && values.size() >= kDirect) {
        _digest->Add(values);
        return;
      }
      if (_size == _capacity) {
        MakeRoom(values.size(), arena);
      }
      const auto part =
        values.first(std::min<size_t>(values.size(), _capacity - _size));
      absl::c_copy(part, _values + _size);
      _size += static_cast<uint32_t>(part.size());
      values = values.subspan(part.size());
    }
  }

  void Merge(const Collector& other, bool take, duckdb::ArenaAllocator& arena) {
    if (take && Empty()) {
      *this = other;
      return;
    }
    if (other._digest) {
      if (_digest) {
        _digest->Merge(*other._digest);
      } else {
        _digest = take ? other._digest : New(arena, *other._digest);
      }
    }
    Add(std::span<const T>{other._values, other._size}, arena);
  }

  void Quantiles(std::span<const float> positions, T* out) {
    SDB_ASSERT(!Empty());
    if (!_digest) {
      ExactQuantiles(std::span{_values, _size}, positions, out);
      return;
    }
    Flush();
    _digest->Quantiles(positions, out);
  }

  template<typename Writer>
  void Write(Writer& writer) {
    if (_digest) {
      Flush();
      writer.Varint(0);
      _digest->Write(writer);
    } else {
      writer.Varint(_size);
      writer.Values(std::span<const T>{_values, _size});
    }
  }

  template<typename Reader>
  void Read(Reader& reader, duckdb::ArenaAllocator& arena) {
    SDB_ASSERT(Empty());
    const auto size = reader.Varint();
    if (size == 0) {
      _digest = New(arena);
      _digest->Read(reader);
      return;
    }
    if (size > kExact) {
      reader.Fail("too many values");
    }
    _size = static_cast<uint32_t>(size);
    _capacity = _size;
    _values = reinterpret_cast<T*>(arena.AllocateAligned(_size * sizeof(T)));
    reader.Values(std::span{_values, _size});
  }

 private:
  static constexpr uint32_t kFirstCapacity = 8;
  static constexpr size_t kDirect = 64;

  template<typename... Args>
  static Digest* New(duckdb::ArenaAllocator& arena, const Args&... args) {
    auto* const memory = arena.AllocateAligned(sizeof(Digest));
    if constexpr (sizeof...(Args) == 0) {
      return new (memory) Digest;
    } else {
      return new (memory) Digest(args...);
    }
  }

  void Flush() {
    _digest->Add(std::span<const T>{_values, _size});
    _size = 0;
  }

  IRS_NO_INLINE void MakeRoom(size_t wanted, duckdb::ArenaAllocator& arena) {
    if (_capacity >= kExact) {
      if (!_digest) {
        _digest = New(arena);
      }
      Flush();
      return;
    }
    const auto capacity = std::clamp(
      std::bit_ceil(_size +
                    static_cast<uint32_t>(std::min<size_t>(wanted, kExact))),
      kFirstCapacity, kExact);
    _values = reinterpret_cast<T*>(
      arena.ReallocateAligned(reinterpret_cast<duckdb::data_ptr_t>(_values),
                              _capacity * sizeof(T), capacity * sizeof(T)));
    _capacity = capacity;
  }

  T* _values;
  Digest* _digest;
  uint32_t _size;
  uint32_t _capacity;
};

}  // namespace irs::quantile
