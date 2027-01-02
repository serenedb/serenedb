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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/serializer/byte_cursor.hpp"

namespace irs::encoding {

IRS_FORCE_INLINE inline void PrefetchBytes(const byte_type* from,
                                           size_t bytes) noexcept {
  constexpr size_t kLine = 64;
  for (size_t at = 0; at < bytes; at += kLine) {
    __builtin_prefetch(from + at);
  }
}

using Buffer = ScratchVector<byte_type>;

inline constexpr size_t kBlockAlign = 64;
inline constexpr size_t kReadSlack = 64;

template<typename T>
IRS_FORCE_INLINE T ReadAs(const byte_type* from) noexcept {
  T value;
  std::memcpy(&value, from, sizeof(value));
  return value;
}

template<typename T>
IRS_FORCE_INLINE void WriteAs(byte_type* to, const T& value) noexcept {
  std::memcpy(to, &value, sizeof(value));
}

IRS_FORCE_INLINE inline byte_type* Grow(Buffer& out, size_t bytes) {
  const size_t size = out.size();
  out.resize(size + bytes);
  return out.data() + size;
}

template<typename T>
IRS_FORCE_INLINE void PutAs(Buffer& out, T value) {
  WriteAs(Grow(out, sizeof(value)), value);
}

inline void Align(Buffer& out) {
  const size_t gap = -out.size() & (kBlockAlign - 1);
  std::fill_n(Grow(out, gap), gap, byte_type{0});
}

struct ValueList {
  size_t size = 0;
  size_t begin = 0;
  size_t end = 0;
};

struct PartErrors {
  [[noreturn]] static void Throw(const char* what);
};

inline void CheckPart(bool holds) {
  if (!holds) [[unlikely]] {
    PartErrors::Throw("its layout doesn't fit its rows");
  }
}

class PartCursor : public duckdb::ByteCursor<PartErrors> {
 public:
  explicit PartCursor(std::span<const byte_type> part,
                      std::span<const byte_type> source = {}) noexcept
    : ByteCursor{part.data(), part.size()}, _source{source} {}

  const byte_type* Take(size_t bytes) {
    const auto* const from = Data() + Position();
    Advance(bytes);
    return from;
  }

  uint64_t ReadShort(size_t bytes) {
    uint64_t value = 0;
    CheckPart(bytes <= sizeof(value));
    std::memcpy(&value, Take(bytes), bytes);
    return value;
  }

  void Align() { Advance(-Position() & (kBlockAlign - 1)); }

  PartCursor Source() const noexcept { return PartCursor{_source}; }

  PartCursor TakeInSource() {
    auto there = Source();
    there.Advance(ReadVarint());
    return there;
  }

  void CheckEnd() const {
    if (!AtEnd()) [[unlikely]] {
      PartErrors::Throw("its layout doesn't end where its bytes do");
    }
  }

 private:
  std::span<const byte_type> _source;
};

}  // namespace irs::encoding
