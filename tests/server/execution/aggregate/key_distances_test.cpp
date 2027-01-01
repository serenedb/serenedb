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

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <random>
#include <unordered_set>
#include <vector>

#include "iresearch/vector/size.hpp"
#include "server/execution/aggregate/key_distances.hpp"

namespace {

using Rng = std::mt19937_64;

constexpr double kKeysPerTable = 20'000;
constexpr double kManyKeys = 1e9;

uint64_t Hash(uint64_t key) { return Rng{key}(); }

double PartThatATableFinds(const std::vector<uint64_t>& hashes, size_t groups) {
  std::unordered_set<uint64_t> table;
  size_t found = 0;
  for (const auto hash : hashes) {
    found += !table.insert(hash).second;
    if (table.size() == groups) {
      table.clear();
    }
  }
  return static_cast<double>(found) / static_cast<double>(hashes.size());
}

class KeyDistancesTest : public testing::Test {
 protected:
  template<typename NextKey>
  void Note(size_t count, const NextKey& next) {
    std::vector<uint64_t> chunk(STANDARD_VECTOR_SIZE);
    for (size_t noted = 0; noted < count; noted += chunk.size()) {
      for (auto& hash : chunk) {
        hash = Hash(next());
      }
      _distances.Note(chunk, chunk.size());
      _hashes.insert(_hashes.end(), chunk.begin(), chunk.end());
    }
  }

  irs::KeyDistances _distances;
  std::vector<uint64_t> _hashes;
};

TEST_F(KeyDistancesTest, TellsWhatATableOfAnySizeFinds) {
  constexpr double kError = 0.1;
  Rng rng{1};
  for (const size_t keys : {5'000, 40'000, 150'000}) {
    SCOPED_TRACE(keys);
    _distances = {};
    _hashes.clear();
    Note(1'000'000, [&] { return rng() % keys; });
    const auto returns = _distances.Ask(kKeysPerTable);
    for (const size_t groups : {20'000, 80'000, 300'000}) {
      SCOPED_TRACE(groups);
      EXPECT_NEAR(PartThatATableFinds(_hashes, groups),
                  returns.PartFound(static_cast<double>(groups), 1'000'000),
                  kError);
    }
  }
}

TEST_F(KeyDistancesTest, NewKeysAndFrequentKeys) {
  Rng rng{2};
  uint64_t next = 1'000'000;
  Note(200'000, [&] { return ++next; });
  EXPECT_EQ(0, _distances.Ask(kKeysPerTable).PartFound(20'000, kManyKeys));
  Note(600'000, [&] { return rng() % 2 == 0 ? rng() % 10 : ++next; });
  EXPECT_NEAR(0.5, _distances.Ask(kKeysPerTable).PartFound(20'000, kManyKeys),
              0.15);
  Note(200'000, [&] { return rng() % 10; });
  EXPECT_LT(0.8, _distances.Ask(kKeysPerTable).PartFound(20'000, kManyKeys));
}

TEST_F(KeyDistancesTest, ChunksThatStoreNextToNothingCountAsFound) {
  Note(100'000, [next = uint64_t{0}]() mutable { return ++next; });
  const std::vector<uint64_t> chunk(STANDARD_VECTOR_SIZE, Hash(1));
  for (size_t i = 0; i != 200; ++i) {
    _distances.Note(chunk, 1);
  }
  EXPECT_LT(0.8, _distances.Ask(kKeysPerTable).PartFound(20'000, kManyKeys));
}

}  // namespace
