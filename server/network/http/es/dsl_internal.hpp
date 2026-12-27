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

#include "connector/functions/es_date.hpp"
#include "connector/functions/es_date_math.hpp"
#include "network/http/es/dsl.hpp"
#include "network/http/es/json_value.hpp"

// What the parts of a search body are translated with.
namespace sdb::network::http::es {

enum class FieldKind : uint8_t {
  Unmapped,
  Text,
  Keyword,
  Number,
  Boolean,
  Date,
  Ip,
  Binary,
  Geo,
  Vector,
};

struct Field {
  std::string_view name;
  FieldKind kind = FieldKind::Unmapped;
  std::string_view type;
  std::string column;  // as it is stored
  std::string sql;     // without the values an ignore_above ignores
  std::string term;    // as the conditions of a query read it
  bool indexed = false;
  bool searchable = true;  // by the index or by the column
  bool positions = true;
  std::string_view scorer;  // empty = BM25 as it is by default
  std::string_view ignore_above;
  std::string_view format;  // of a date
  bool in_format = false;   // the query names it
  connector::EsDateContext dates;
  std::string_view dictionary;  // of a text
  std::string_view search_dictionary;
  std::string_view quote_dictionary;
  std::string_view normalization;  // of a keyword
  bool flat = false;               // a match scores no more than its boost
  double factor = 0;               // of a scaled_float
  // The value that every document has, empty = there is none yet.
  std::string_view constant;
};

Field FindField(const FieldTypes& fields, std::string_view name);
// Refuses what can't be sorted and aggregated by.
Field SortableField(const FieldTypes& fields, std::string_view name);
bool IsNanos(const Field& field);
std::string ValueSql(const Field& field);
// A value to compare with ValueSql, or to have instead of it.
std::string ValueLiteral(JsonValue value, Field field);
connector::EsDateFormat ParseFormat(std::string_view format);

enum class Scoring : uint8_t {
  Scored,
  // A filter of a query that scores: the index has to be told not to.
  Hidden,
  // Nobody asks for the score.
  None,
};

double CheckedBoost(double boost);

// What a query looks for in a field, to mark it there.
struct Mark {
  std::string field;       // as SQL
  std::string dictionary;  // empty for a keyword
  // The query of a text, a condition on a keyword.
  std::string sql;
};

struct Scope {
  const FieldTypes& fields;
  std::string_view index;
  Lookups* lookups = nullptr;
  Scoring scoring = Scoring::Scored;
  bool negated = false;
  double boost = 1;
  connector::EsDateContext dates;
  std::string_view filters;  // as in SearchRequest
  // How many neighbours a kNN query finds if it doesn't say so.
  int64_t size = 0;
  std::vector<Mark>* marks = nullptr;  // for a highlight
  bool Scored() const { return scoring == Scoring::Scored; }

  Scope Boosted(double factor) const {
    auto out = *this;
    out.boost = CheckedBoost(boost * factor);
    return out;
  }
};

// Doesn't score if the scope doesn't.
Filter ReadFilter(JsonValue value, const Scope& scope);

}  // namespace sdb::network::http::es
