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
#include <random>
#include <set>

#include "iresearch/utils/containers/bit_tree.hpp"
#include "iresearch/utils/containers/bitset.hpp"

namespace {

class BitTreeTest : public testing::TestWithParam<size_t> {
 protected:
  size_t Expected(size_t at) const {
    const auto it = _values.lower_bound(at);
    return it == _values.end() ? GetParam() : *it;
  }

  void Check(const irs::BitTree& tree) const {
    ASSERT_EQ(GetParam(), tree.Size());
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

INSTANTIATE_TEST_SUITE_P(Sizes, BitTreeTest,
                         testing::Values(0, 1, 63, 64, 65, 4095, 4096, 4097,
                                         262144, 262145, 1000000));

}  // namespace
