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
#include <cstring>
#include <span>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"

namespace irs::encoding {

IRS_FORCE_INLINE inline uint64_t BitsAt(const byte_type* in, size_t bit,
                                        unsigned bits) noexcept {
  const auto* const at = in + bit / 8;
  const auto shift = static_cast<unsigned>(bit % 8);
  const uint64_t value = ReadAs<uint64_t>(at) >> shift | uint64_t{at[8]}
                                                           << 1 << (63 - shift);
  return value & ~uint64_t{0} >> (64 - bits);
}

template<typename T>
void UnpackFrom(const byte_type* in, size_t bit, unsigned bits, size_t count,
                T* out) noexcept;

class BitSink {
 public:
  BitSink(byte_type* out, size_t bit) noexcept
    : _out{out + bit / 8},
      _held{bit % 8 == 0 ? 0 : uint64_t{*_out}},
      _bits{static_cast<unsigned>(bit % 8)} {}

  IRS_FORCE_INLINE void Put(uint64_t value, unsigned width) noexcept {
    if (width > 56) [[unlikely]] {
      PutShort(value & 0xFFFFFFFF, 32);
      PutShort(value >> 32, width - 32);
    } else {
      PutShort(value, width);
    }
  }

 private:
  IRS_FORCE_INLINE void PutShort(uint64_t value, unsigned width) noexcept {
    _held |= value << _bits;
    std::memcpy(_out, &_held, sizeof(_held));
    _bits += width;
    const unsigned whole = _bits / 8;
    _out += whole;
    _held = whole == 8 ? 0 : _held >> 8 * whole;
    _bits %= 8;
  }

  byte_type* _out;
  uint64_t _held;
  unsigned _bits;
};

class PackedLine {
 public:
  void Open(PartCursor& in, size_t count);

  IRS_FORCE_INLINE uint64_t operator[](size_t index) const noexcept {
    const uint64_t line = _base + index * _step;
    return _bits == 0 ? line : line + BitsAt(_rest, index * _bits, _bits);
  }

  template<typename T>
  void Copy(size_t first, size_t count, T* out) const noexcept;

  bool Constant() const noexcept { return _bits == 0 && _step == 0; }

 private:
  const byte_type* _rest = nullptr;
  uint64_t _base = 0;
  uint64_t _step = 0;
  unsigned _bits = 0;
};

size_t PackedLineBytes(std::span<const uint64_t> values) noexcept;

void WritePackedLine(std::span<const uint64_t> values, Buffer& out);

void WriteExactLine(uint64_t first, uint64_t step, Buffer& out);

}  // namespace irs::encoding
