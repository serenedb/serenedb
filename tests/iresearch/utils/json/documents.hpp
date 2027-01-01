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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/json/ranges.hpp"

namespace tests::json {

using duckdb::DConstants;
using duckdb::idx_t;
using duckdb::JsonRangeOrigin;
using duckdb::JsonRangeStart;

inline constexpr std::string_view kBom = "\xEF\xBB\xBF";

struct Walker {
  int64_t depth = 0;
  bool in_string = false;
  bool escape = false;
};

inline void Step(Walker& walker, char c) {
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

inline JsonRangeOrigin Origin(const Walker& walker) {
  if (!walker.in_string) {
    return JsonRangeOrigin::OUTSIDE;
  }
  return walker.escape ? JsonRangeOrigin::ESCAPED : JsonRangeOrigin::STRING;
}

inline JsonRangeStart ReferenceTransfer(std::string_view text,
                                        JsonRangeOrigin origin,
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

inline void AddString(std::mt19937_64& rng, std::string& out) {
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

inline void AddSpace(std::mt19937_64& rng, std::string& out, bool pretty) {
  if (pretty && rng() % 2 == 0) {
    out += '\n';
    out.append(rng() % 4, '\t');
  } else if (rng() % 4 == 0) {
    out += ' ';
  }
}

inline void AddValue(std::mt19937_64& rng, std::string& out, idx_t depth,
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

inline void AddTopLevelValue(std::mt19937_64& rng, std::string& text,
                             bool pretty) {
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

inline void MakeDocument(std::mt19937_64& rng, idx_t values,
                         JsonRangeOrigin origin, Document& document) {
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

inline idx_t ReferenceSeparator(const Document& document, idx_t begin,
                                idx_t end) {
  const auto it = absl::c_lower_bound(document.separators, begin);
  return it != document.separators.end() && *it < end
           ? *it - begin
           : DConstants::INVALID_INDEX;
}

inline bool SameStart(const JsonRangeStart& left, const JsonRangeStart& right) {
  return left.origin == right.origin && left.depth == right.depth;
}

inline bool InsideBom(const Document& document, idx_t position) {
  return document.bom && position > 0 && position < kBom.size();
}

}  // namespace tests::json
