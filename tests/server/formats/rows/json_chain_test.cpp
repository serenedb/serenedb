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
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <string_view>
#include <utility>

#include "iresearch/utils/json/ranges.hpp"
#include "server/formats/rows/chain.hpp"
#include "tests/iresearch/utils/json/documents.hpp"

namespace {

using namespace tests::json;

using duckdb::JsonArraySeparator;
using duckdb::JsonRangeEntry;
using duckdb::JsonRangeTransfer;
using duckdb::JsonRangeTransfers;
using duckdb::JsonValueStart;

void CheckChain(uint64_t seed, JsonRangeOrigin origin) {
  const bool array = origin == JsonRangeOrigin::BEFORE_ARRAY;
  std::mt19937_64 rng{seed};
  for (idx_t round = 0; round < 200; ++round) {
    Document document;
    ASSERT_NO_FATAL_FAILURE(
      MakeDocument(rng, 1 + rng() % 40, origin, document));
    const std::string_view text = document.text;
    const idx_t range_bytes =
      std::max<idx_t>(3, text.size() / (1 + rng() % 128) + rng() % 3);
    const idx_t count = (text.size() + range_bytes - 1) / range_bytes;
    const auto bytes_at = [&](idx_t range) {
      return text.substr(range * range_bytes, range_bytes);
    };
    duckdb::RowChain<JsonRangeStart, JsonRangeEntry, duckdb::JSON_RANGE_ORIGINS>
      chain;
    JsonRangeStart first;
    if (!array) {
      first.origin = JsonRangeOrigin::OUTSIDE;
    }
    chain.Assign(count, first);
    for (idx_t range = 0; range < count; ++range) {
      const auto bytes = bytes_at(range);
      if (array && range == 0) {
        chain.Publish(range, std::to_underlying(JsonRangeOrigin::BEFORE_ARRAY),
                      JsonRangeTransfer(bytes.data(), bytes.size(),
                                        JsonRangeOrigin::BEFORE_ARRAY, true),
                      count);
        continue;
      }
      JsonRangeEntry outside;
      JsonRangeEntry string;
      JsonRangeTransfers(bytes.data(), bytes.size(), outside, string);
      chain.Publish(range, std::to_underlying(JsonRangeOrigin::OUTSIDE),
                    outside, count);
      chain.Publish(range, std::to_underlying(JsonRangeOrigin::STRING), string,
                    count);
    }
    for (idx_t range = 1; range < count; ++range) {
      const auto begin = range * range_bytes;
      const auto start = chain.StartState(
        range, count, [&](idx_t missing, const JsonRangeStart& from) {
          const auto bytes = bytes_at(missing);
          return JsonRangeTransfer(bytes.data(), bytes.size(), from.origin,
                                   array && missing == 0);
        });
      ASSERT_TRUE(SameStart(start, document.states[begin]));
      const auto bytes = bytes_at(range);
      const auto separator =
        array ? JsonArraySeparator(bytes.data(), bytes.size(), start)
              : JsonValueStart(bytes.data(), bytes.size(), start);
      ASSERT_EQ(ReferenceSeparator(document, begin, begin + bytes.size()),
                separator);
      if (array && separator != DConstants::INVALID_INDEX) {
        // Verify ownership in place to avoid collecting commas twice.
        ASSERT_TRUE(
          absl::c_binary_search(document.separators, begin + separator));
      }
    }
  }
}

TEST(JsonChainTest, ChainedArrayRangesResolveStartsAndOwnDisjointElements) {
  CheckChain(1121, JsonRangeOrigin::BEFORE_ARRAY);
}

TEST(JsonChainTest, ChainedUnstructuredRangesResolveTheirStarts) {
  CheckChain(2111, JsonRangeOrigin::OUTSIDE);
}

}  // namespace
