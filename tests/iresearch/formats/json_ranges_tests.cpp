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
#include <iresearch/common/constants.hpp>
#include <iresearch/common/json_document.hpp>
#include <iresearch/formats/json_ranges.hpp>
#include <iresearch/formats/row_chain.hpp>
#include <iresearch/utils/tracked.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests_shared.hpp"

namespace {

using duckdb::DConstants;
using duckdb::idx_t;
using duckdb::JsonArraySeparator;
using duckdb::JsonRangeEntry;
using duckdb::JsonRangeOrigin;
using duckdb::JsonRangeStart;
using duckdb::JsonRangeTransfer;
using duckdb::JsonRangeTransfers;
using duckdb::JsonValueStart;

constexpr std::string_view kBom = "\xEF\xBB\xBF";

struct Walker {
  int64_t depth = 0;
  bool in_string = false;
  bool escape = false;
};

void Step(Walker& walker, char c) {
  const bool escaped = std::exchange(walker.escape, false);
  if (!escaped && c == '\\') {
    walker.escape = true;
    return;
  }
  if (!escaped && c == '"') {
    walker.in_string = !walker.in_string;
    return;
  }
  if (walker.in_string) {
    return;
  }
  if (c == '{' || c == '[') {
    ++walker.depth;
  } else if (c == '}' || c == ']') {
    --walker.depth;
  }
}

JsonRangeOrigin Origin(const Walker& walker) {
  if (!walker.in_string) {
    return JsonRangeOrigin::OUTSIDE;
  }
  return walker.escape ? JsonRangeOrigin::ESCAPED : JsonRangeOrigin::STRING;
}

JsonRangeStart ReferenceTransfer(std::string_view text, JsonRangeOrigin origin,
                                 bool file_start) {
  Walker walker;
  if (origin == JsonRangeOrigin::BEFORE_ARRAY) {
    if (file_start && text.starts_with(kBom)) {
      text.remove_prefix(kBom.size());
    }
    // Abseil matches DuckDB's ASCII space set without using the scanner.
    while (!text.empty() && absl::ascii_isspace(text.front())) {
      text.remove_prefix(1);
    }
    if (text.empty()) {
      return {.origin = JsonRangeOrigin::BEFORE_ARRAY, .depth = 0};
    }
  } else {
    walker.in_string = origin != JsonRangeOrigin::OUTSIDE;
    walker.escape = origin == JsonRangeOrigin::ESCAPED;
  }
  for (const char c : text) {
    Step(walker, c);
  }
  return {.origin = Origin(walker), .depth = walker.depth};
}

struct Document {
  std::string text;
  std::vector<JsonRangeStart> states;
  std::vector<idx_t> separators;
  idx_t open = 0;
  bool bom = false;
};

void AddString(std::mt19937_64& rng, std::string& out) {
  out += '"';
  const idx_t pieces = rng() % 12;
  for (idx_t i = 0; i < pieces; ++i) {
    switch (rng() % 12) {
      case 0:
        out += "\\\"";
        break;
      case 1:
        out.append(2 * (rng() % 70), '\\');
        break;
      case 2:
        out += "\\\\\\\"";
        break;
      case 3:
        out += "[{";
        break;
      case 4:
        out += "}]";
        break;
      case 5:
        out += ", ";
        break;
      case 6:
        out += "\\n\\u00e9";
        break;
      case 7:
        out += "\xC3\xA9:";
        break;
      default:
        out.append(1 + rng() % 40, static_cast<char>('a' + rng() % 26));
        break;
    }
  }
  out += '"';
}

void AddSpace(std::mt19937_64& rng, std::string& out, bool pretty) {
  if (pretty && rng() % 2 == 0) {
    out += '\n';
    out.append(rng() % 4, '\t');
  } else if (rng() % 4 == 0) {
    out += ' ';
  }
}

void AddValue(std::mt19937_64& rng, std::string& out, idx_t depth,
              bool pretty) {
  switch (rng() % (depth > 3 ? 4 : 7)) {
    case 0:
      absl::StrAppend(&out, static_cast<int64_t>(rng() % 200000) - 100000);
      break;
    case 1:
    case 3:
      AddString(rng, out);
      break;
    case 2:
      out += rng() % 2 ? "true" : "null";
      break;
    case 4:
    case 6: {
      out += '{';
      const idx_t members = rng() % 5;
      for (idx_t i = 0; i < members; ++i) {
        if (i) {
          out += ',';
        }
        AddSpace(rng, out, pretty);
        AddString(rng, out);
        out += ':';
        AddValue(rng, out, depth + 1, pretty);
      }
      AddSpace(rng, out, pretty);
      out += '}';
      break;
    }
    default: {
      out += '[';
      const idx_t items = rng() % 5;
      for (idx_t i = 0; i < items; ++i) {
        if (i) {
          out += ',';
        }
        AddSpace(rng, out, pretty);
        AddValue(rng, out, depth + 1, pretty);
      }
      out += ']';
      break;
    }
  }
}

void AddTopLevelValue(std::mt19937_64& rng, std::string& text, bool pretty) {
  switch (rng() % 4) {
    case 0:
      AddString(rng, text);
      break;
    case 1:
      text += '[';
      AddValue(rng, text, 1, pretty);
      text += ']';
      break;
    default:
      text += '{';
      AddString(rng, text);
      text += ':';
      AddValue(rng, text, 1, pretty);
      AddSpace(rng, text, pretty);
      text += '}';
      break;
  }
}

void MakeDocument(std::mt19937_64& rng, idx_t values, JsonRangeOrigin origin,
                  Document& document) {
  const bool array = origin == JsonRangeOrigin::BEFORE_ARRAY;
  const bool pretty = rng() % 2 == 0;
  document.bom = rng() % 4 == 0;
  auto& text = document.text;
  if (document.bom) {
    text += kBom;
  }
  text.append(rng() % 3, ' ');
  if (array) {
    if (rng() % 3 == 0) {
      text += "\n\t";
    }
    document.open = text.size();
    text += '[';
  }
  for (idx_t i = 0; i < values; ++i) {
    if (i) {
      text += array ? ',' : (rng() % 2 ? '\n' : ' ');
    }
    AddSpace(rng, text, pretty);
    if (array) {
      AddValue(rng, text, 1, pretty);
    } else {
      AddTopLevelValue(rng, text, pretty);
    }
  }
  if (array) {
    AddSpace(rng, text, pretty);
    text += ']';
  }
  text.append(rng() % 3, '\n');

  Walker walker;
  document.states.reserve(text.size() + 1);
  document.separators.reserve(values);
  for (idx_t position = 0; position < text.size(); ++position) {
    if (array && position <= document.open) {
      document.states.emplace_back(JsonRangeOrigin::BEFORE_ARRAY, 0);
    } else {
      document.states.emplace_back(Origin(walker), walker.depth);
    }
    if (position < document.open) {
      continue;
    }
    const char c = text[position];
    if (!walker.in_string && !walker.escape) {
      const bool separator =
        array ? walker.depth == 1 && c == ','
              : walker.depth == 0 && (c == '{' || c == '[' || c == '"');
      if (separator) {
        document.separators.push_back(position);
      }
    }
    Step(walker, c);
  }
  document.states.emplace_back(Origin(walker), walker.depth);
  ASSERT_EQ(0, walker.depth);
  ASSERT_FALSE(walker.in_string);
  if (!array) {
    ASSERT_EQ(values, document.separators.size());
  }
}

idx_t ReferenceSeparator(const Document& document, idx_t begin, idx_t end) {
  const auto it = absl::c_lower_bound(document.separators, begin);
  return it != document.separators.end() && *it < end
           ? *it - begin
           : DConstants::INVALID_INDEX;
}

bool SameStart(const JsonRangeStart& left, const JsonRangeStart& right) {
  return left.origin == right.origin && left.depth == right.depth;
}

bool InsideBom(const Document& document, idx_t position) {
  return document.bom && position > 0 && position < kBom.size();
}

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

TEST(JsonRangesTest, ChainedArrayRangesResolveStartsAndOwnDisjointElements) {
  CheckChain(1121, JsonRangeOrigin::BEFORE_ARRAY);
}

TEST(JsonRangesTest, UnstructuredValuesStartAtTopLevelFromEverySplit) {
  CheckSplits(2112, JsonRangeOrigin::OUTSIDE);
}

TEST(JsonRangesTest, ChainedUnstructuredRangesResolveTheirStarts) {
  CheckChain(2111, JsonRangeOrigin::OUTSIDE);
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
