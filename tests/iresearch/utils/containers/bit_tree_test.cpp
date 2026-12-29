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
#include <set>
#include <vector>

#include "iresearch/utils/containers/bit_tree.hpp"
#include "iresearch/utils/containers/bitset.hpp"

namespace {

class BitTreeTest : public testing::TestWithParam<size_t> {
 protected:
  size_t Expected(size_t at) const {
    const auto it = _values.lower_bound(at);
    return it == _values.end() ? GetParam() : *it;
  }

  void Fill(irs::BitTree& tree, std::mt19937_64& random, size_t count) {
    for (size_t i = 0; i < count && GetParam() != 0; ++i) {
      const size_t value = random() % GetParam();
      _values.insert(value);
      tree.Set(value);
    }
  }

  void CheckCollect(const irs::BitTree& tree, size_t begin, size_t end,
                    size_t room) const {
    std::vector<uint32_t> found;
    std::vector<uint32_t> buffer(room);
    size_t at = begin;
    while (const size_t count = tree.Collect(at, end, buffer)) {
      ASSERT_LE(count, room);
      found.insert(found.end(), buffer.begin(), buffer.begin() + count);
    }
    const std::vector<uint32_t> expected{_values.lower_bound(begin),
                                         _values.lower_bound(end)};
    ASSERT_EQ(expected, found);
  }

  void Check(const irs::BitTree& tree) const {
    ASSERT_EQ(GetParam(), tree.Size());
    ASSERT_EQ(_values.size(), tree.Count());
    if (!_values.empty()) {
      ASSERT_EQ(*_values.rbegin(), tree.Last());
    }
    size_t found = 0;
    for (size_t at = tree.Next(0); at < tree.Size(); at = tree.Next(at + 1)) {
      ASSERT_TRUE(_values.contains(at));
      ++found;
    }
    ASSERT_EQ(_values.size(), found);
    for (const size_t value : _values) {
      ASSERT_EQ(value, tree.Next(value));
      ASSERT_EQ(Expected(value + 1), tree.Next(value + 1));
    }
    for (size_t at = 0; at <= GetParam(); at += 1 + GetParam() / 1000) {
      ASSERT_EQ(Expected(at), tree.Next(at));
      if (at < GetParam()) {
        ASSERT_EQ(_values.contains(at), tree.Test(at));
      }
    }
    for (const size_t room : {1, 7, 64, 2048}) {
      CheckCollect(tree, 0, GetParam(), room);
      CheckCollect(tree, GetParam() / 3, GetParam() - GetParam() / 5, room);
      CheckCollect(tree, GetParam() / 2, GetParam() / 2, room);
    }
    ASSERT_EQ(GetParam(), tree.Next(GetParam()));
  }

  std::set<size_t> _values;
};

TEST_P(BitTreeTest, FindsTheNextValue) {
  std::mt19937_64 random{GetParam()};
  irs::DynamicBitset bits{GetParam()};
  const auto add = [&](auto& to, auto set) {
    if (GetParam() != 0) {
      const size_t value = random() % GetParam();
      _values.insert(value);
      set(to, value);
    }
  };
  for (size_t i = 0; i < 3; ++i) {
    add(bits, [](auto& to, size_t value) { to.set(value); });
  }
  irs::BitTree tree{std::move(bits)};
  Check(tree);
  for (const size_t count : {1, 10, 100, 1000}) {
    for (size_t i = 0; i < count; ++i) {
      add(tree, [](auto& to, size_t value) { to.Set(value); });
    }
    Check(tree);
  }
}

TEST_P(BitTreeTest, MergesAndClears) {
  std::mt19937_64 random{GetParam()};
  irs::BitTree tree{GetParam()};
  Check(tree);
  for (const size_t count : {1, 10, 1000}) {
    irs::BitTree other{GetParam()};
    Fill(tree, random, count);
    Fill(other, random, count);
    tree.Merge(other);
    Check(tree);
  }
  tree.Clear();
  _values.clear();
  Check(tree);
  Fill(tree, random, 100);
  Check(tree);
}

INSTANTIATE_TEST_SUITE_P(Sizes, BitTreeTest,
                         testing::Values(0, 1, 63, 64, 65, 4095, 4096, 4097,
                                         262144, 262145, 1000000));

}  // namespace
