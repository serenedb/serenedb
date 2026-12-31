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

#include <cstddef>
#include <cstdint>

#include "iresearch/utils/encoding/packed_block_kernels.hpp"

namespace irs::bitpack {

#define IRS_PACKED_BLOCK_OF(T)                                               \
  template const BlockKernels<T>& BlockKernelsOf<T>(BlockLevel) noexcept;    \
  template void PackBlock(const T*, size_t, unsigned, T, byte_type*)         \
    noexcept;                                                                \
  template void UnpackBlock(const byte_type*, size_t, unsigned, T, T*)       \
    noexcept;                                                                \
  template void PackSteps(const T*, size_t, unsigned, T, byte_type*)         \
    noexcept;                                                                \
  template void UnpackSteps(const byte_type*, size_t, unsigned, T, T, T*)    \
    noexcept;                                                                \
  template void SumSteps(const byte_type*, unsigned, T, T, StepLanes<T>&)    \
    noexcept;

IRS_PACKED_BLOCK_OF(uint8_t)
IRS_PACKED_BLOCK_OF(uint16_t)
IRS_PACKED_BLOCK_OF(uint32_t)
IRS_PACKED_BLOCK_OF(uint64_t)

#undef IRS_PACKED_BLOCK_OF

}  // namespace irs::bitpack
