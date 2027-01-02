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
#include <array>
#include <cstdint>
#include <random>
#include <vector>

#include "iresearch/utils/encoding/pivot_tree.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

void Check(const std::vector<uint64_t>& counts, std::mt19937_64& gen) {
  const size_t symbols = counts.size();
  const auto depths = DepthsFor(counts);
  PivotTree tree;
  tree.Build(depths, symbols);
  Buffer head;
  tree.Write(head);
  const tests::GuardedPart head_part{head};
  PartCursor in{head_part.Bytes()};
  PivotTree read;
  read.Open(in, symbols);
  ASSERT_TRUE(in.AtEnd());
  const auto sides = tree.Sides();
  const auto rarest = static_cast<uint8_t>(
    std::max_element(depths.begin(), depths.begin() + symbols) -
    depths.begin());
  std::discrete_distribution<uint32_t> usual{counts.begin(), counts.end()};
  for (const size_t count :
       {size_t{1}, size_t{7}, size_t{64}, size_t{1000}, size_t{1024}}) {
    for (const int kind : {0, 1, 2}) {
      for (const size_t begin : {0, 5}) {
        std::vector<uint8_t> values(count);
        size_t bits = begin;
        for (auto& value : values) {
          do {
            value = kind == 0   ? static_cast<uint8_t>(usual(gen))
                    : kind == 1 ? static_cast<uint8_t>(gen() % symbols)
                                : rarest;
          } while (counts[value] == 0);
          bits += depths[value];
        }
        std::vector<byte_type> packed((bits + 7) / 8 + 64);
        auto padded = values;
        padded.resize(count + 64);
        ASSERT_EQ(
          bits, tree.Pack(sides, {padded.data(), count}, packed.data(), begin));
        packed.resize((bits + 7) / 8);
        const tests::GuardedPart part{packed};
        std::vector<uint8_t> back(count + 64);
        ASSERT_EQ(bits, read.Unpack(part.Data(), begin, count, back.data()));
        back.resize(count);
        ASSERT_EQ(values, back)
          << symbols << " symbols, " << count << " values of kind " << kind;
      }
    }
  }
}

TEST(PivotTreeTest, EveryNumberOfSymbolsComesBack) {
  std::mt19937_64 gen{11};
  for (size_t symbols = 1; symbols <= kMostSymbols; ++symbols) {
    for (const uint64_t skew : {1, 2, 5}) {
      std::vector<uint64_t> counts(symbols);
      uint64_t count = 1;
      for (auto& x : counts) {
        x = count + gen() % count;
        count = std::min<uint64_t>(count * skew, uint64_t{1} << 30);
      }
      std::shuffle(counts.begin(), counts.end(), gen);
      if (symbols > 3) {
        counts[gen() % symbols] = 0;
      }
      SCOPED_TRACE(testing::Message() << symbols << " symbols, skew " << skew);
      ASSERT_NO_FATAL_FAILURE(Check(counts, gen));
    }
  }
}

TEST(PivotTreeTest, ABlockOfTheDeepestSymbolComesBack) {
  std::mt19937_64 gen{12};
  std::vector<uint64_t> counts{1, 1};
  while (counts.size() != kMostSymbols) {
    counts.push_back(counts.end()[-1] + counts.end()[-2]);
  }
  const auto depths = DepthsFor(counts);
  ASSERT_EQ(kDeepestSymbol, *std::max_element(depths.begin(), depths.end()));
  Check(counts, gen);
}

}  // namespace
