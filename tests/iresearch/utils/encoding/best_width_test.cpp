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

#include "iresearch/utils/encoding/best_width.hpp"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <vector>

#include "iresearch/utils/encoding/row_set.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace irs::encoding;

template<typename U>
void Check(const std::vector<U>& values) {
  const size_t rows = values.size();
  const auto set_bits = [&](size_t outside) {
    return 8.0 * ShapeOf(outside, rows).bytes;
  };
  const auto top = static_cast<unsigned>(
    std::bit_width(*std::max_element(values.begin(), values.end())));
  const auto found = BestWidth(values.data(), rows, top, set_bits);
  double least = static_cast<double>(rows) * top;
  for (unsigned bits = 0; bits != top; ++bits) {
    const auto outside = static_cast<size_t>(
      std::count_if(values.begin(), values.end(), [&](U value) {
        return static_cast<unsigned>(std::bit_width(value)) > bits;
      }));
    ASSERT_EQ(outside, CountWider(values.data(), rows, bits));
    if (outside * 4 <= rows) {
      least = std::min(least, static_cast<double>(rows * bits) +
                                set_bits(outside) +
                                static_cast<double>(outside * (top - bits)));
    }
  }
  ASSERT_EQ(least, found.cost);
  ASSERT_EQ(found.outside, found.bits == top
                             ? 0
                             : CountWider(values.data(), rows, found.bits));
}

template<typename U>
void CheckEveryTail() {
  std::mt19937_64 gen{43};
  constexpr auto kBits = std::numeric_limits<U>::digits;
  for (const size_t rows : {size_t{1}, size_t{100}, kBlockRows}) {
    for (int usual = 0; usual <= kBits; ++usual) {
      for (const unsigned wide_of_hundred : {0, 1, 5, 20, 24, 26, 60}) {
        SCOPED_TRACE(testing::Message()
                     << rows << " rows, " << usual << " bits, "
                     << wide_of_hundred << "% wider");
        std::vector<U> values(rows);
        for (auto& value : values) {
          const auto bits = gen() % 100 < wide_of_hundred ? kBits : usual;
          value = static_cast<U>(
            bits == 0 ? 0 : gen() >> (64 - static_cast<unsigned>(bits)));
        }
        ASSERT_NO_FATAL_FAILURE(Check(values));
      }
    }
  }
}

TEST(BestWidthTest, FindsTheCheapestWidthForAnyTail) {
  CheckEveryTail<uint8_t>();
  CheckEveryTail<uint16_t>();
  CheckEveryTail<uint32_t>();
  CheckEveryTail<uint64_t>();
}

}  // namespace
