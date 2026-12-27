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

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "utils/json_builder.hpp"

namespace sdb::network::http::es {

struct HighlightOptions {
  std::string before = "<em>";
  std::string after = "</em>";
  // In UTF-16 units, as all lengths here; 0 = whole sentences.
  int64_t fragment_size = 100;
  int64_t fragments = 5;  // 0 = the whole value
  int64_t no_match_size = 0;
  bool by_score = false;
  bool html = false;
  // Marks what the query finds in other text fields too.
  bool any_field = false;
  std::string query;  // raw, empty = the one of the search
};

struct HighlightedField {
  std::string name;  // or a pattern
  HighlightOptions options;
};

// The columns of a document that a hit's `highlight` is made of.
struct Highlight {
  std::string name;
  HighlightOptions options;
  std::string value;  // as SQL
  // As SQL, the bytes where each match starts and ends in the value, which
  // overlap where phrases do.
  std::string matches;
  bool analyzed = false;
};

// Longer texts are not analyzed again.
inline constexpr size_t kMaxHighlighted = 1'000'000;

// The `highlight` of a search body. A DslError if there is something wrong.
std::vector<HighlightedField> ReadHighlight(std::string_view json);

// Appends the array of fragments and returns true if there are any. matches is
// a list as text, such as [0, 3, 8, 11].
bool AppendHighlight(const Highlight& highlight, std::string_view value,
                     std::string_view matches, utils::JsonBuilder& sb);

}  // namespace sdb::network::http::es
