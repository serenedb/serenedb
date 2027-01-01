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
#include <span>

#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/row_set.hpp"

namespace irs::encoding {

class BlockBounds {
 public:
  void Open(PartCursor& in, size_t rows) {
    _least.Open(in, BlocksOf(rows));
    _bits.Open(in, BlocksOf(rows));
  }

  template<typename U>
  ValueRange<U> At(size_t block, U bias) const noexcept {
    const auto bits =
      static_cast<unsigned>(std::min<uint64_t>(_bits[block], 64));
    return RangeUpTo(static_cast<U>(_least[block]), Ones(bits), bias);
  }

 private:
  PackedLine _least;
  PackedLine _bits;
};

bool ExcludeBlocks(std::span<const uint64_t> least,
                   std::span<const uint64_t> most) noexcept;

void WriteBlockBounds(std::span<const uint64_t> least,
                      std::span<const uint64_t> most, Buffer& out);

}  // namespace irs::encoding
