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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sdb::network::http::es {

// What query_string and simple_query_string stand for. A clause without a field
// searches the fields of the query.
struct LuceneQuery {
  enum class Kind : uint8_t {
    Text,
    Phrase,
    Prefix,
    Wildcard,  // text keeps its escapes
    Regexp,
    Fuzzy,
    Range,
    MatchAll,
    Bool,
  };

  enum class Occur : uint8_t {
    Should,
    Must,
    MustNot,
  };

  using Clauses = std::vector<std::pair<Occur, LuceneQuery>>;

  Kind kind = Kind::Text;
  std::optional<std::string> field = {};
  std::string text = {};
  // Range: a bound that is missing is open.
  std::optional<std::string> low = {};
  std::optional<std::string> high = {};
  bool includes_low = false;
  bool includes_high = false;
  // Fuzzy: empty for the default of the query.
  std::string fuzziness = {};
  // Phrase: nullopt for the default of the query.
  std::optional<int64_t> slop = {};
  double boost = 1;
  Clauses clauses = {};
};

// The clauses that a text is in its field: each of its words, the text as a
// whole, or none, and then the text is as if it weren't there.
using LuceneWords = absl::FunctionRef<std::vector<std::string>(
  LuceneQuery::Kind, const std::optional<std::string>&, std::string_view)>;

// Empty: the query matches nothing.
std::optional<LuceneQuery> ParseQueryString(std::string_view query,
                                            bool conjunction,
                                            LuceneWords words);

// The operators simple_query_string knows.
enum SimpleQueryFlags : uint16_t {
  kSimpleAnd = 1 << 0,
  kSimpleNot = 1 << 1,
  kSimpleOr = 1 << 2,
  kSimplePrefix = 1 << 3,
  kSimplePhrase = 1 << 4,
  kSimplePrecedence = 1 << 5,
  kSimpleEscape = 1 << 6,
  kSimpleWhitespace = 1 << 7,
  kSimpleFuzzy = 1 << 8,
  kSimpleNear = 1 << 9,
  kSimpleAll = (1 << 10) - 1,
};

// "AND|PREFIX", in any case.
uint16_t ParseSimpleQueryFlags(std::string_view flags);

std::optional<LuceneQuery> ParseSimpleQueryString(std::string_view query,
                                                  uint16_t flags,
                                                  bool conjunction,
                                                  LuceneWords words);

}  // namespace sdb::network::http::es
