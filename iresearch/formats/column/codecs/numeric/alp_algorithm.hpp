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

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <vector>

#include "iresearch/types.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/packed_block.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs::alp {

template<typename T>
struct Decimals;

template<>
struct Decimals<float> {
  static constexpr uint8_t kMaxExponent = 10;
  static constexpr std::array<float, kMaxExponent + 1> kPowers{
    1e0F, 1e1F, 1e2F, 1e3F, 1e4F, 1e5F, 1e6F, 1e7F, 1e8F, 1e9F, 1e10F,
  };
  static constexpr std::array<float, kMaxExponent + 1> kFractions{
    1e0F, 1e-1F, 1e-2F, 1e-3F, 1e-4F, 1e-5F, 1e-6F, 1e-7F, 1e-8F, 1e-9F, 1e-10F,
  };
};

template<>
struct Decimals<double> {
  static constexpr uint8_t kMaxExponent = 18;
  static constexpr std::array<double, kMaxExponent + 1> kPowers{
    1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,
    1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
  };
  static constexpr std::array<double, kMaxExponent + 1> kFractions{
    1e0,   1e-1,  1e-2,  1e-3,  1e-4,  1e-5,  1e-6,  1e-7,  1e-8,  1e-9,
    1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18,
  };
};

struct Exponents {
  uint8_t exponent = 0;
  uint8_t factor = 0;
};

template<typename T>
IRS_FORCE_INLINE T DecodeValue(int64_t integer, Exponents exponents) noexcept {
  return static_cast<T>(static_cast<double>(integer)) *
         Decimals<T>::kPowers[exponents.factor] *
         Decimals<T>::kFractions[exponents.exponent];
}

template<typename Integer, typename T>
std::vector<Exponents> FindCandidates(
  std::span<const ScratchVector<T>> samples);

template<typename Integer, typename T>
Exponents ChooseExponents(std::span<const Exponents> candidates,
                          std::span<const T> values) noexcept;

template<typename Integer>
struct Encoded {
  size_t exceptions = 0;
  Integer substitute = 0;
};

template<typename Integer, typename T>
Encoded<Integer> Encode(std::span<const T> values, Exponents exponents,
                        Integer* integers, uint16_t* exceptions) noexcept;

template<typename Integer>
struct Frame {
  Integer base = 0;
  uint8_t bits = 0;
};

template<typename Integer>
Frame<Integer> FrameOf(std::span<const Integer> integers) noexcept;

template<typename T, typename Offset>
class Decoder {
 public:
  Decoder(Exponents exponents, int64_t base, unsigned bits) noexcept;

  Decoder(bitpack::BlockLevel level, Exponents exponents, int64_t base,
          unsigned bits) noexcept;

  Offset Base() const noexcept { return _base; }

  void Decode(const Offset* integers, size_t count, T* out) const noexcept {
    _convert(integers, count, _rest, _factor, _fraction, out);
  }

 private:
  void (*_convert)(const Offset* integers, size_t count, uint64_t rest,
                   T factor, T fraction, T* out) noexcept;
  uint64_t _rest = 0;
  T _factor;
  T _fraction;
  Offset _base = 0;
};

template<typename T>
[[nodiscard]] IRS_FORCE_INLINE bool PatchExceptions(
  const byte_type* positions, const byte_type* exceptions, size_t count,
  std::span<T> values) noexcept {
  for (size_t i = 0; i != count; ++i) {
    uint16_t position;
    std::memcpy(&position, positions + i * sizeof(position), sizeof(position));
    if (position >= values.size()) [[unlikely]] {
      return false;
    }
    std::memcpy(&values[position], exceptions + i * sizeof(T), sizeof(T));
  }
  return true;
}

}  // namespace irs::codecs::alp
