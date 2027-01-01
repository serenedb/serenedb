////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <random>
#include <set>
#include <vector>

#include "server/function/search/minhash_utils.hpp"

namespace {

TEST(MinHashTest, SignatureIsTheSmallestDistinctHashesInOrder) {
  constexpr auto kLargest = std::numeric_limits<uint64_t>::max();
  std::mt19937_64 random{42};
  for (const size_t size : {0, 1, 2, 42, 1000}) {
    irs::MinHash sketch{size};
    EXPECT_TRUE(sketch.Signature().empty());
    for (const size_t count : {5000, 1, 27, 100}) {
      SCOPED_TRACE(testing::Message() << size << " of " << count);
      for (const uint64_t largest : {uint64_t{count}, kLargest}) {
        sketch.Clear();
        std::set<uint64_t> hashes{0, kLargest};
        for (const auto hash : hashes) {
          sketch.Insert(hash);
        }
        for (size_t i = 0; i < count; ++i) {
          const auto hash = random() % largest;
          sketch.Insert(hash);
          hashes.insert(hash);
          if (i == count / 2) {
            sketch.Signature();
          }
        }
        const auto kept = std::min(hashes.size(), std::max<size_t>(size, 1));
        const auto signature = sketch.Signature();
        EXPECT_EQ(std::vector<uint64_t>(signature.begin(), signature.end()),
                  std::vector<uint64_t>(hashes.begin(),
                                        std::next(hashes.begin(), kept)));
      }
    }
  }
}

}  // namespace
