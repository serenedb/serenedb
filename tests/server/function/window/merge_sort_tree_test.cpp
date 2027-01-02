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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <span>
#include <thread>
#include <tuple>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "server/function/window/merge_sort_tree.hpp"

namespace {

using duckdb::idx_t;

template<typename T>
class Tree : public duckdb::MergeSortTree<T, uint32_t> {
 public:
  using Base = duckdb::MergeSortTree<T, uint32_t>;

  Tree(std::span<const T> values, size_t threads) {
    auto& target = this->Allocate(values.size(), threads,
                                  duckdb::Allocator::DefaultAllocator());
    absl::c_copy(values, target.begin());
    const auto build = [this](idx_t level, idx_t begin, idx_t end,
                              idx_t run_length) {
      if (level != 0) {
        this->BuildRuns(level, begin, end, run_length);
      }
    };
    if (threads == 1) {
      this->template VisitRuns<false>(build);
      return;
    }
    std::vector<std::jthread> workers;
    for (size_t i = 0; i < 8; ++i) {
      workers.emplace_back(
        [this, build] { this->template VisitRuns<true>(build); });
    }
  }
};

template<typename T>
T RandomValue(std::mt19937_64& rng, uint64_t distinct) {
  if constexpr (std::is_integral_v<T>) {
    return static_cast<T>(rng() % distinct);
  } else {
    return {rng() % distinct, rng() % distinct};
  }
}

template<typename T>
void CheckRuns(size_t rows, uint64_t distinct, size_t threads) {
  SCOPED_TRACE(absl::StrCat("rows ", rows, ", distinct ", distinct,
                            ", threads ", threads));
  std::mt19937_64 rng{rows ^ distinct};
  std::vector<T> values(rows);
  absl::c_generate(values, [&] { return RandomValue<T>(rng, distinct); });
  const Tree<T> whole{values, 1};
  const Tree<T> parts{values, threads};
  constexpr idx_t kFanout = Tree<T>::FANOUT;
  constexpr idx_t kCascading = Tree<T>::CASCADING;
  ASSERT_EQ(whole.tree.size(), parts.tree.size());
  idx_t run_length = 1;
  for (size_t level = 1; level < parts.tree.size(); ++level) {
    SCOPED_TRACE(absl::StrCat("level ", level));
    run_length *= kFanout;
    const auto& [elements, cascades] = parts.tree[level];
    auto expected = values;
    for (idx_t begin = 0; begin < rows; begin += run_length) {
      const idx_t size = std::min<idx_t>(run_length, rows - begin);
      absl::c_sort(std::span{expected}.subspan(begin, size));
      if (cascades.empty()) {
        continue;
      }
      const idx_t first =
        kFanout * (begin / run_length) * (run_length / kCascading + 2);
      const idx_t written =
        kFanout * ((size + kCascading - 1) / kCascading + 2);
      ASSERT_TRUE(absl::c_equal(
        std::span{cascades}.subspan(first, written),
        std::span{whole.tree[level].second}.subspan(first, written)));
    }
    ASSERT_TRUE(absl::c_equal(elements, expected));
  }
}

TEST(MergeSortTreeTest, RunsMergedInPartsAreTheRunsMergedWhole) {
  for (const size_t rows : {900, 5000, 40000, 262145, 1300000}) {
    for (const size_t threads : {2, 24, 192}) {
      for (const uint64_t distinct : {1UL, 100UL, 4000000000UL}) {
        CheckRuns<uint32_t>(rows, distinct, threads);
        CheckRuns<std::tuple<idx_t, idx_t>>(rows, distinct, threads);
      }
    }
  }
}

}  // namespace
