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

#include "iresearch/utils/encoding/packed_block.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/packed_block_kernels.hpp"

namespace irs::bitpack {

template<typename T>
void UnpackRange(const byte_type* in, size_t values, unsigned bits,
                 size_t first, size_t count, T* out) noexcept {
  SDB_ASSERT(first + count <= values && values <= kBlockValues);
  if (bits == 0) {
    std::fill_n(out, count, T{0});
    return;
  }
  if (values != kBlockValues) {
    const size_t bit = first * bits;
    duckdb::bitpacking::UnpackValues<T>(
      in + bit / 8, static_cast<uint32_t>(bit % 8), out, count, bits);
    return;
  }
  constexpr unsigned kBits = 8 * sizeof(T);
  constexpr size_t kLanes = kBlockLanes<T>;
  using V = simd::Vec<T, 32 / sizeof(T)>;
  const auto mask = static_cast<T>(~uint64_t{0} >> (64 - bits));
  for (size_t done = 0; done != count;) {
    const size_t index = first + done;
    const size_t here = std::min(count - done, kLanes - index % kLanes);
    const auto* const low = LaneValueAt<T>(in, bits, index);
    const unsigned shift = static_cast<unsigned>(index / kLanes) * bits % kBits;
    const auto* const high =
      low + (shift + bits > kBits ? kLanes * sizeof(T) : 0);
    for (size_t i = 0; i < here; i += simd::kLanes<V>) {
      const auto lows = simd::Load<V>(low + i * sizeof(T));
      const auto highs = simd::Load<V>(high + i * sizeof(T));
      const V both = lows >> static_cast<T>(shift) |
                     highs << T{1} << static_cast<T>(kBits - 1 - shift);
      simd::Store(out + done + i, both & mask);
    }
    done += here;
  }
}

#define IRS_PACKED_BLOCK_OF(T)                                                 \
  template const BlockKernels<T>& BlockKernelsOf<T>(BlockLevel) noexcept;      \
  template void PackBlock(const T*, size_t, unsigned, T, byte_type*) noexcept; \
  template void UnpackBlock(const byte_type*, size_t, unsigned, T,             \
                            T*) noexcept;                                      \
  template void UnpackRange(const byte_type*, size_t, unsigned, size_t,        \
                            size_t, T*) noexcept;                              \
  template void PackSteps(const T*, size_t, unsigned, T, byte_type*) noexcept; \
  template void UnpackSteps(const byte_type*, size_t, unsigned, T, T,          \
                            T*) noexcept;                                      \
  template void SumSteps(const byte_type*, unsigned, T, T,                     \
                         StepLanes<T>&) noexcept;

IRS_PACKED_BLOCK_OF(uint8_t)
IRS_PACKED_BLOCK_OF(uint16_t)
IRS_PACKED_BLOCK_OF(uint32_t)
IRS_PACKED_BLOCK_OF(uint64_t)

#undef IRS_PACKED_BLOCK_OF

}  // namespace irs::bitpack
