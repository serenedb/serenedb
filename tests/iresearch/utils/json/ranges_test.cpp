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
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/utils/json/documents.hpp"

namespace {

using namespace tests::json;

using duckdb::DConstants;
using duckdb::idx_t;
using duckdb::JsonArraySeparator;
using duckdb::JsonRangeEntry;
using duckdb::JsonRangeOrigin;
using duckdb::JsonRangeStart;
using duckdb::JsonRangeTransfer;
using duckdb::JsonRangeTransfers;
using duckdb::JsonValueStart;

void CheckSplits(uint64_t seed, JsonRangeOrigin origin) {
  const bool array = origin == JsonRangeOrigin::BEFORE_ARRAY;
  std::mt19937_64 rng{seed};
  for (idx_t round = 0; round < 60; ++round) {
    Document document;
    ASSERT_NO_FATAL_FAILURE(
      MakeDocument(rng, 1 + rng() % 12, origin, document));
    const std::string_view text = document.text;
    const idx_t size = text.size();
    for (idx_t begin = 0; begin <= size; ++begin) {
      if (array && InsideBom(document, begin)) {
        continue;
      }
      const idx_t ends[] = {
        size,
        std::min<idx_t>(size, begin + rng() % 200),
        std::min<idx_t>(size, begin + 64),
        std::max(begin, document.open),
      };
      const auto truth = document.states[begin];
      // Arrays also split at the outer bracket and keep the BOM intact.
      for (const auto end : std::span{ends}.first(array ? 4 : 3)) {
        if (array && InsideBom(document, end)) {
          continue;
        }
        const auto bytes = text.substr(begin, end - begin);
        const auto* data = bytes.data();
        const auto span = bytes.size();
        if (!array) {
          ASSERT_EQ(ReferenceSeparator(document, begin, end),
                    JsonValueStart(data, span, truth));
          continue;
        }
        const bool file_start = begin == 0;
        const auto expected =
          ReferenceTransfer(bytes, truth.origin, file_start);
        const auto entry =
          JsonRangeTransfer(data, span, truth.origin, file_start);
        ASSERT_TRUE(entry.computed);
        ASSERT_TRUE(SameStart(entry.end, expected));
        ASSERT_TRUE(SameStart(truth.Next(entry), document.states[end]));

        JsonRangeEntry outside;
        JsonRangeEntry string;
        JsonRangeTransfers(data, span, outside, string);
        ASSERT_TRUE(
          SameStart(outside.end,
                    ReferenceTransfer(bytes, JsonRangeOrigin::OUTSIDE, false)));
        ASSERT_TRUE(
          SameStart(string.end,
                    ReferenceTransfer(bytes, JsonRangeOrigin::STRING, false)));
        const auto escaped =
          JsonRangeTransfer(data, span, JsonRangeOrigin::ESCAPED, false);
        ASSERT_TRUE(
          SameStart(escaped.end,
                    ReferenceTransfer(bytes, JsonRangeOrigin::ESCAPED, false)));
        if (begin != 0) {
          ASSERT_EQ(ReferenceSeparator(document, begin, end),
                    JsonArraySeparator(data, span, truth));
        }
      }
    }
  }
}

TEST(JsonRangesTest, TransfersFollowTheBytesFromEveryOrigin) {
  CheckSplits(20261121, JsonRangeOrigin::BEFORE_ARRAY);
}

TEST(JsonRangesTest, ArrayRangeWithoutAnOpeningBracketOwnsNoElement) {
  constexpr std::string_view kText = "  {\"a\": 1}, [2]";
  constexpr JsonRangeStart kStart{.origin = JsonRangeOrigin::BEFORE_ARRAY,
                                  .depth = 0};
  ASSERT_EQ(DConstants::INVALID_INDEX,
            JsonArraySeparator(kText.data(), kText.size(), kStart));
  ASSERT_EQ(DConstants::INVALID_INDEX,
            JsonArraySeparator(kText.data(), 2, kStart));
}

TEST(JsonRangesTest, UnstructuredValuesStartAtTopLevelFromEverySplit) {
  CheckSplits(2112, JsonRangeOrigin::OUTSIDE);
}

void ReferenceCommas(std::string_view text, irs::TrackedVector<idx_t>& found) {
  found.clear();
  char previous = '[';
  const auto space = [](char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
  };
  for (idx_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (space(c)) {
      continue;
    }
    if (c == '"') {
      for (++i; i < text.size() && text[i] != '"'; ++i) {
        i += text[i] == '\\';
      }
    } else if (c == ',' && previous != '[' && previous != '{' &&
               previous != ',' && previous != ':') {
      idx_t next = i + 1;
      while (next < text.size() && space(text[next])) {
        ++next;
      }
      if (next < text.size() && (text[next] == ']' || text[next] == '}')) {
        found.push_back(i);
      }
    }
    previous = c;
  }
}

TEST(JsonRangesTest, TrailingCommasOutsideStringsAcrossBlockBoundaries) {
  std::mt19937 rng{42};
  constexpr char kStructure[] = {'[', ']', '{', '}',  ',',
                                 ',', ':', ' ', '\n', '1'};
  constexpr char kInside[] = {'a', ',', ']', '}', ' ', '"', '\\'};
  irs::TrackedVector<idx_t> commas;
  irs::TrackedVector<idx_t> expected;
  std::string text;
  std::string copy;
  for (idx_t round = 0; round < 20000; ++round) {
    text.clear();
    const idx_t tokens = rng() % 80;
    for (idx_t i = 0; i < tokens; ++i) {
      if (rng() % 5) {
        text += kStructure[rng() % sizeof(kStructure)];
        continue;
      }
      text += '"';
      for (idx_t length = rng() % 12; length > 0; --length) {
        const char c = kInside[rng() % sizeof(kInside)];
        if (c == '"' || c == '\\') {
          text += '\\';
        }
        text += c;
      }
      text += '"';
    }
    // A zeroed destination makes every uncopied byte observable.
    copy.assign(text.size(), '\0');
    const bool any = duckdb::CopyWithoutJSONTrailingCommas(
      text.data(), text.size(), copy.data(), commas);
    ReferenceCommas(text, expected);
    ASSERT_EQ(!expected.empty(), any);
    ASSERT_EQ(expected, commas);
    for (const auto comma : expected) {
      text[comma] = ' ';
    }
    ASSERT_EQ(text, copy);
  }
}

TEST(JsonRangesTest, FirstUnescapedQuoteEndsAStringAcrossBlockBoundaries) {
  const auto reference = [](std::string_view text) -> idx_t {
    idx_t pos = 1;
    while (pos < text.size() && text[pos] != '"') {
      pos += text[pos] == '\\' ? 2 : 1;
    }
    return pos < text.size() ? pos + 1 : DConstants::INVALID_INDEX;
  };
  std::mt19937 rng{11};
  constexpr char kAlphabet[] = {'a', '\\', '"', ' '};
  std::string text;
  text.reserve(200);
  for (idx_t round = 0; round < 3000; ++round) {
    text = '"';
    const idx_t size = rng() % 200;
    for (idx_t i = 0; i < size; ++i) {
      text += kAlphabet[rng() % sizeof(kAlphabet)];
    }
    ASSERT_EQ(reference(text), duckdb::JsonStringEnd(text.data(), text.size()))
      << "text " << text;
  }
  ASSERT_EQ(DConstants::INVALID_INDEX, duckdb::JsonStringEnd("\"abc", 4));
  ASSERT_EQ(5, duckdb::JsonStringEnd("\"a\\\\\"b", 6));
  ASSERT_EQ(6, duckdb::JsonStringEnd("\"a\\\"b\"", 6));
}

}  // namespace
