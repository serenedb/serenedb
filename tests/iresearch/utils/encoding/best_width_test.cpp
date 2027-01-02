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

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <vector>

#include "iresearch/utils/encoding/best_width.hpp"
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
  const auto found = BestWidth(values.data(), rows, top, top, set_bits);
  double least = static_cast<double>(rows) * top;
  for (unsigned bits = 0; bits != top; ++bits) {
    const auto outside = static_cast<size_t>(
      std::count_if(values.begin(), values.end(), [&](U value) {
        return static_cast<unsigned>(std::bit_width(value)) > bits;
      }));
    ASSERT_EQ(outside, CountWider(values.data(), rows, bits));
    if (outside * 4 <= rows) {
      least =
        std::min(least, static_cast<double>(rows * bits) + set_bits(outside) +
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

template<typename U>
void CheckRange(const std::vector<U>& values) {
  const size_t rows = values.size();
  const auto set_bits = [&](size_t outside) {
    return 8.0 * ShapeOf(outside, rows).bytes;
  };
  const U most = *std::max_element(values.begin(), values.end());
  const auto plain =
    BestWidth(values.data(), rows, static_cast<unsigned>(std::bit_width(most)),
              static_cast<unsigned>(std::bit_width(most)), set_bits);
  auto rests = values;
  const auto range = BestRange(rests.data(), rows, most, set_bits);
  ASSERT_LE(range.width.cost, plain.cost);
  size_t outside = 0;
  for (size_t i = 0; i != rows; ++i) {
    ASSERT_EQ(values[i], static_cast<U>(rests[i] + range.low));
    const bool below = values[i] < range.low;
    const bool wrapped = rests[i] > range.most;
    ASSERT_EQ(below, wrapped);
    outside +=
      static_cast<unsigned>(std::bit_width(rests[i])) > range.width.bits ? 1
                                                                         : 0;
  }
  ASSERT_EQ(outside, range.width.outside);
}

template<typename U>
void CheckEveryBand() {
  std::mt19937_64 gen{44};
  constexpr auto kMost = std::numeric_limits<U>::max();
  for (const size_t rows : {size_t{1}, size_t{100}, kBlockRows}) {
    for (int band = 0; band <= std::numeric_limits<U>::digits; ++band) {
      for (const unsigned low_of_thousand : {0, 2, 40, 240, 260, 700}) {
        for (const unsigned high_of_thousand : {0, 5}) {
          SCOPED_TRACE(testing::Message()
                       << rows << " rows, a band of " << band << " bits, "
                       << low_of_thousand << " of 1000 below it, "
                       << high_of_thousand << " above");
          const auto width = static_cast<U>(
            band == 0 ? 0 : uint64_t{kMost} >> (8 * sizeof(U) - band));
          const auto from = static_cast<U>((kMost - width) / 4 * 3);
          std::vector<U> values(rows);
          for (auto& value : values) {
            const auto kind = gen() % 1000;
            const auto any = static_cast<U>(gen());
            value = kind < low_of_thousand ? static_cast<U>(any % 9)
                    : kind >= 1000 - high_of_thousand
                      ? static_cast<U>(kMost - any % 9)
                      : static_cast<U>(from + (any & width));
          }
          values[gen() % rows] = 0;
          ASSERT_NO_FATAL_FAILURE(CheckRange(values));
        }
      }
    }
  }
}

TEST(BestWidthTest, ABaseAboveAFewLowValuesIsNeverDearer) {
  CheckEveryBand<uint8_t>();
  CheckEveryBand<uint16_t>();
  CheckEveryBand<uint32_t>();
  CheckEveryBand<uint64_t>();
}

TEST(BestWidthTest, AFewLowValuesDontWidenTheBand) {
  std::vector<uint64_t> values(kBlockRows, uint64_t{1} << 40);
  for (size_t i = 0; i != values.size(); ++i) {
    values[i] += i % 16;
  }
  values[7] = 0;
  values[500] = 12345;
  values[900] = uint64_t{1} << 39;
  const auto range =
    BestRange(values.data(), values.size(), (uint64_t{1} << 40) + 15,
              [](size_t outside) { return 16.0 * outside; });
  EXPECT_EQ(uint64_t{1} << 40, range.low);
  EXPECT_EQ(4, range.width.bits);
  EXPECT_EQ(3, range.width.outside);
}

TEST(BestWidthTest, FindsTheCheapestWidthForAnyTail) {
  CheckEveryTail<uint8_t>();
  CheckEveryTail<uint16_t>();
  CheckEveryTail<uint32_t>();
  CheckEveryTail<uint64_t>();
}

}  // namespace
