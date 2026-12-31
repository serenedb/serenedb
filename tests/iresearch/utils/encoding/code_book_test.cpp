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

#include "iresearch/utils/encoding/code_book.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <random>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/encoding/guarded_part.hpp"

namespace {

using namespace irs;
using namespace irs::encoding;

TEST(PivotTreeTest, SymbolsOfEveryAlphabetComeBack) {
  std::mt19937 gen{7};
  for (size_t symbols = 2; symbols <= kMostSymbols; ++symbols) {
    for (const double skew : {0.0, 0.5, 1.0, 2.0}) {
      std::vector<double> weights(symbols);
      for (size_t i = 0; i != symbols; ++i) {
        weights[i] = std::pow(static_cast<double>(i + 1), -skew);
      }
      std::shuffle(weights.begin(), weights.end(), gen);
      std::discrete_distribution<int> pick{weights.begin(), weights.end()};
      for (const size_t count :
           {size_t{1}, size_t{31}, size_t{32}, size_t{33}, size_t{700},
            size_t{1024}}) {
        std::vector<uint8_t> values(count);
        SymbolCounts counts{};
        std::fill_n(counts.begin(), symbols, 1);
        for (auto& value : values) {
          value = static_cast<uint8_t>(pick(gen));
          ++counts[value];
        }
        const auto depths = DepthsFor({counts.data(), symbols});
        double kraft = 0;
        size_t bits = 0;
        for (size_t i = 0; i != symbols; ++i) {
          ASSERT_NE(0, depths[i]);
          ASSERT_GE(kDeepestSymbol, depths[i]);
          kraft += std::pow(0.5, depths[i]);
          bits += (counts[i] - 1) * depths[i];
        }
        ASSERT_EQ(1.0, kraft);
        PivotTree tree;
        tree.Build(depths, symbols);
        Buffer head;
        tree.Write(head);
        const size_t lead = gen() % 8;
        std::vector<byte_type> body((lead + bits + 7) / 8 + 8);
        ASSERT_EQ(lead + bits,
                  tree.Pack(tree.Sides(), values, body.data(), lead));
        body.resize((lead + bits + 7) / 8);
        const tests::GuardedPart head_part{head};
        const tests::GuardedPart part{body};
        PartCursor in{head_part.Bytes()};
        PivotTree read;
        read.Open(in, symbols);
        ASSERT_TRUE(in.AtEnd());
        std::vector<uint8_t> back(count + 64);
        ASSERT_EQ(lead + bits,
                  read.Unpack(part.Data(), lead, count, back.data()));
        back.resize(count);
        ASSERT_EQ(values, back) << symbols << " symbols, skew " << skew;
      }
    }
  }
}

TEST(CodeBookTest, CodesComeBackWholeAndByPick) {
  std::mt19937_64 gen{8};
  for (const size_t pieces :
       {size_t{1}, size_t{2}, size_t{40}, size_t{300}, size_t{3000},
        size_t{32000}}) {
    for (const double skew : {0.0, 0.8, 1.3}) {
      std::vector<uint32_t> counts(pieces);
      for (size_t i = 0; i != pieces; ++i) {
        counts[i] = 1 + static_cast<uint32_t>(
                          1e5 * std::pow(static_cast<double>(i + 1), -skew));
      }
      std::discrete_distribution<uint32_t> pick{counts.begin(), counts.end()};
      for (const bool binned : {false, true}) {
        CodeBook book;
        if (binned) {
          book.SetBins(counts);
        } else {
          book.SetFixed(pieces);
        }
        Buffer head;
        book.Write(head);
        const tests::GuardedPart head_part{head};
        PartCursor in{head_part.Bytes()};
        CodeBook read;
        read.Open(in);
        ASSERT_TRUE(in.AtEnd());
        for (const size_t count : {size_t{1}, size_t{5}, size_t{1023},
                                   size_t{1024}}) {
          std::vector<uint16_t> codes(count);
          for (auto& code : codes) {
            code = static_cast<uint16_t>(pick(gen));
          }
          Buffer packed;
          book.Pack(codes, packed);
          const tests::GuardedPart part{packed};
          std::vector<uint16_t> back(count + 64);
          read.Unpack(part.Data(), count, back.data());
          back.resize(count);
          ASSERT_EQ(codes, back)
            << pieces << " pieces, skew " << skew << (binned ? " binned" : "");
          CodeBook::Classes classes;
          for (int i = 0; i != 8; ++i) {
            const size_t from = gen() % count;
            const size_t some = 1 + gen() % (count - from);
            std::vector<uint16_t> picked(some);
            read.Pick(part.Data(), 0, count, from, some, classes,
                      picked.data());
            ASSERT_TRUE(std::equal(picked.begin(), picked.end(),
                                   codes.begin() +
                                     static_cast<ptrdiff_t>(from)))
              << pieces << " pieces, skew " << skew
              << (binned ? " binned" : "") << ", " << some << " of " << count
              << " from " << from << ", " << read.Bins() << " bins";
          }
        }
      }
    }
  }
}

}  // namespace
