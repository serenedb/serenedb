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

#include "iresearch/utils/encoding/block_bounds.hpp"

#include <absl/algorithm/container.h>

#include <bit>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"

namespace irs::encoding {

bool ExcludeBlocks(std::span<const uint64_t> least,
                   std::span<const uint64_t> most) noexcept {
  SDB_ASSERT(!least.empty() && least.size() == most.size());
  double inside = 0;
  for (size_t block = 0; block != least.size(); ++block) {
    inside += static_cast<double>(most[block] - least[block]);
  }
  const uint64_t all = *absl::c_max_element(most) - *absl::c_min_element(least);
  return 2 * inside <=
         static_cast<double>(all) * static_cast<double>(least.size());
}

void WriteBlockBounds(std::span<const uint64_t> least,
                      std::span<const uint64_t> most, Buffer& out) {
  std::vector<uint64_t> bits(least.size());
  for (size_t block = 0; block != bits.size(); ++block) {
    bits[block] =
      static_cast<uint64_t>(std::bit_width(most[block] - least[block]));
  }
  WritePackedLine(least, out);
  WritePackedLine(bits, out);
}

}  // namespace irs::encoding
