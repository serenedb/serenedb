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
#include <iresearch/common/enums/order_type.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/storage/table/row_group_reorderer.hpp>
#include <random>
#include <vector>

#include "connector/scan/least_keys.h"

namespace sdb::connector {
namespace {

duckdb::RowGroupOrderKey Key(int64_t value) {
  return duckdb::RowGroupOrderKeys::Get(duckdb::Value::BIGINT(value),
                                        duckdb::OrderType::ASCENDING,
                                        duckdb::OrderByNullType::NULLS_LAST);
}

TEST(LeastKeysTest, KnowsTheLastOfTheWantedKeys) {
  std::mt19937_64 rng{17};
  for (size_t round = 0; round != 500; ++round) {
    const bool distinct = rng() % 2 != 0;
    const size_t wanted = 1 + rng() % (round % 2 == 0 ? 5 : 200);
    const size_t runs = 1 + rng() % 5;
    const int64_t values = 1 + static_cast<int64_t>(rng() % 500);
    SCOPED_TRACE(absl::StrCat(wanted, " of ", values, " values in ", runs,
                              " runs", distinct ? ", distinct" : ""));
    LeastKeys all{wanted, distinct};
    std::vector<int64_t> expected;
    for (size_t run = 0; run != runs; ++run) {
      LeastKeys least{wanted, distinct};
      for (size_t i = rng() % 400; i != 0; --i) {
        const auto value = static_cast<int64_t>(rng() % values);
        least.Add(Key(value));
        expected.push_back(value);
      }
      all.Add(least);
      absl::c_sort(expected);
      if (distinct) {
        expected.erase(std::unique(expected.begin(), expected.end()),
                       expected.end());
      }
      const auto* last = all.Last();
      ASSERT_EQ(expected.size() >= wanted, last != nullptr);
      if (last) {
        ASSERT_EQ(Key(expected[wanted - 1]), *last);
      }
    }
  }
}

}  // namespace
}  // namespace sdb::connector
