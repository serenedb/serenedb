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

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::bitpack {

inline constexpr size_t kBlockValues = 1024;

template<typename T>
inline constexpr size_t kBlockRows = 8 * sizeof(T);

template<typename T>
inline constexpr size_t kBlockLanes = kBlockValues / kBlockRows<T>;

inline constexpr size_t kValueReach = sizeof(uint64_t) - 1;

constexpr size_t PackedBytes(size_t values, unsigned bits) noexcept {
  return (values * bits + 7) / 8;
}

template<typename T>
struct BlockKernels {
  using Pack = void (*)(const T* in, byte_type* out, T base) noexcept;
  using Unpack = void (*)(const byte_type* in, T* out, T base) noexcept;
  using Sum = void (*)(const byte_type* in, T* sums, T least, T first,
                       T* starts) noexcept;

  std::array<Pack, kBlockRows<T> + 1> pack;
  std::array<Unpack, kBlockRows<T> + 1> unpack;
  std::array<Sum, kBlockRows<T> + 1> sum;
  void (*order)(const T* sums, const T* starts, T* out) noexcept;
};

enum class BlockLevel : uint8_t {
  Baseline,
  Avx512,
};

inline BlockLevel BestBlockLevel() noexcept {
  return HasAvx512Vbmi2() ? BlockLevel::Avx512 : BlockLevel::Baseline;
}

template<typename T>
const BlockKernels<T>& BlockKernelsOf(BlockLevel level) noexcept;

template<typename T>
inline const BlockKernels<T>& kBestBlockKernels =
  BlockKernelsOf<T>(BestBlockLevel());

template<typename T>
void PackBlock(const T* in, size_t values, unsigned bits, T base,
               byte_type* out) noexcept;

template<typename T>
void UnpackBlock(const byte_type* in, size_t values, unsigned bits, T base,
                 T* out) noexcept;

template<typename T>
void PackSteps(const T* in, size_t values, unsigned bits, T least,
               byte_type* out) noexcept;

template<typename T>
void UnpackSteps(const byte_type* in, size_t values, unsigned bits, T first,
                 T least, T* out) noexcept;

template<typename T>
struct StepLanes {
  alignas(64) std::array<T, kBlockValues> sums;
  alignas(64) std::array<T, kBlockLanes<T>> starts;
};

template<typename T>
void SumSteps(const byte_type* in, unsigned bits, T first, T least,
              StepLanes<T>& lanes) noexcept;

template<typename T>
IRS_FORCE_INLINE T StepValue(const StepLanes<T>& lanes, size_t index) noexcept {
  const size_t lane = index / kBlockRows<T>;
  const size_t row = index % kBlockRows<T>;
  return static_cast<T>(lanes.starts[lane] +
                        lanes.sums[row * kBlockLanes<T> + lane]);
}

template<typename T>
IRS_FORCE_INLINE const byte_type* LaneValueAt(const byte_type* in,
                                              unsigned bits,
                                              size_t index) noexcept {
  constexpr size_t kLanes = kBlockLanes<T>;
  const size_t bit = index / kLanes * bits;
  return in + (bit / (8 * sizeof(T)) * kLanes + index % kLanes) * sizeof(T);
}

template<typename T>
IRS_FORCE_INLINE T LaneValue(const byte_type* in, unsigned bits,
                             size_t index) noexcept {
  constexpr unsigned kBits = 8 * sizeof(T);
  constexpr size_t kLanes = kBlockLanes<T>;
  if (bits == 0) {
    return 0;
  }
  const auto* const at = LaneValueAt<T>(in, bits, index);
  const unsigned shift = static_cast<unsigned>(index / kLanes) * bits % kBits;
  T low;
  T high;
  std::memcpy(&low, at, sizeof(T));
  std::memcpy(&high, at + (shift + bits > kBits ? kLanes * sizeof(T) : 0),
              sizeof(T));
  const uint64_t value = uint64_t{low} >> shift | uint64_t{high}
                                                    << 1 << (kBits - 1 - shift);
  return static_cast<T>(value & ~uint64_t{0} >> (64 - bits));
}

template<typename T>
IRS_FORCE_INLINE T StreamValue(const byte_type* in, unsigned bits,
                               size_t index) noexcept {
  const size_t first = index * bits;
  const size_t end = (first + bits + 7) / 8;
  const auto reach = static_cast<unsigned>(end * 8 - first);
  uint64_t value;
  std::memcpy(&value, in + end - sizeof(value), sizeof(value));
  if (reach <= 64) {
    value >>= 64 - reach;
  } else {
    value = value << (reach - 64) | in[end - sizeof(value) - 1] >> (72 - reach);
  }
  return static_cast<T>(value & ~uint64_t{0} >> (64 - bits));
}

template<typename T>
void UnpackRange(const byte_type* in, size_t values, unsigned bits,
                 size_t first, size_t count, T* out) noexcept;

template<typename T>
IRS_FORCE_INLINE T BlockValue(const byte_type* in, size_t values, unsigned bits,
                              size_t index) noexcept {
  SDB_ASSERT(index < values && values <= kBlockValues);
  if (bits == 0) {
    return 0;
  }
  return values == kBlockValues ? LaneValue<T>(in, bits, index)
                                : StreamValue<T>(in, bits, index);
}

}  // namespace irs::bitpack
