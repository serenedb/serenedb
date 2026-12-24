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

#include "network/http/es/dsl.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <simdjson.h>

#include <string_view>

#include "connector/functions/es_mapping.h"
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::network::http::es {
namespace {

// ES caps from + size at index.max_result_window.
constexpr int64_t kMaxResultWindow = 10000;

using JsonValue = simdjson::ondemand::value;
using JsonObject = simdjson::ondemand::object;

// Translation failures throw this and the entry points turn it into a 400;
// the message is the ES error reason.
struct DslError {
  std::string type;
  std::string reason;
};

[[noreturn]] void Fail(std::string_view reason,
                       std::string_view type = "illegal_argument_exception") {
  throw DslError{std::string{type}, std::string{reason}};
}

std::string_view Key(auto& field) {
  std::string_view key;
  if (field.unescaped_key().get(key) != simdjson::SUCCESS) {
    Fail("malformed query");
  }
  return key;
}

JsonValue Value(auto& field) {
  JsonValue value;
  if (field.value().get(value) != simdjson::SUCCESS) {
    Fail("malformed query");
  }
  return value;
}

JsonObject Object(JsonValue value, std::string_view what) {
  JsonObject object;
  if (value.get_object().get(object) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be an object"));
  }
  return object;
}

std::string String(JsonValue value, std::string_view what) {
  std::string_view text;
  if (value.get_string().get(text) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be a string"));
  }
  return std::string{text};
}

int64_t Int(JsonValue value, std::string_view what) {
  int64_t v = 0;
  if (value.get_int64().get(v) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be an integer"));
  }
  return v;
}

bool IsJsonInteger(std::string_view token) {
  absl::ConsumePrefix(&token, "-");
  return !token.empty() && token.front() != '0' &&
         absl::c_all_of(token, absl::ascii_isdigit);
}

// A term/range scalar as a SQL literal: strings quoted (the column's type
// drives any cast, e.g. a date column compared to an ISO string), numbers
// embedded as their exact JSON token, booleans as keywords; against a string
// column every value is its JSON text.
std::string Scalar(JsonValue value, std::string_view what, bool as_text) {
  simdjson::ondemand::json_type type;
  if (value.type().get(type) != simdjson::SUCCESS) {
    Fail(absl::StrCat("malformed value for [", what, "]"));
  }
  switch (type) {
    case simdjson::ondemand::json_type::string:
      return SqlLiteral(String(value, what));
    case simdjson::ondemand::json_type::number: {
      std::string_view token = value.raw_json_token();
      while (!token.empty() && (token.back() == ' ' || token.back() == '\n' ||
                                token.back() == '\t' || token.back() == '\r')) {
        token.remove_suffix(1);
      }
      if (value.get_number().error() != simdjson::SUCCESS &&
          !IsJsonInteger(token)) {
        Fail(absl::StrCat("malformed number for [", what, "]"),
             "parsing_exception");
      }
      return as_text ? SqlLiteral(token) : std::string{token};
    }
    case simdjson::ondemand::json_type::boolean: {
      bool v = false;
      if (value.get_bool().get(v) != simdjson::SUCCESS) {
        Fail(absl::StrCat("malformed value for [", what, "]"));
      }
      if (as_text) {
        return SqlLiteral(v ? "true" : "false");
      }
      return v ? "TRUE" : "FALSE";
    }
    default:
      Fail(
        absl::StrCat("[", what, "] must be a string, a number or a boolean"));
  }
}

struct Clause {
  std::string sql;
  bool uses_match = false;
};

void RefuseDisabled(const FieldTypes& fields, std::string_view name) {
  if (const auto it = fields.find(connector::EsTopName(name));
      it != fields.end() && it->second.type == connector::kEsDisabledType) {
    Fail(absl::StrCat("field [", name,
                      "] cannot be searched, sorted or aggregated: [",
                      it->first,
                      "] holds objects, arrays or dotted names, which are "
                      "stored in _source only yet"));
  }
}

std::string_view TypeOf(const FieldTypes& fields, std::string_view name) {
  if (name == "_id") {
    return "keyword";
  }
  const auto it = fields.find(name);
  if (it == fields.end() || it->second.type == connector::kEsDisabledType) {
    RefuseDisabled(fields, name);
    return {};
  }
  return it->second.type;
}

std::string FieldSql(const FieldTypes& fields, std::string_view name) {
  const auto it = fields.find(name);
  if (it == fields.end() || it->second.column.empty()) {
    return SqlIdentifier(name);
  }
  const auto& [_, column, ignore_above, format, old_date] = it->second;
  return ignore_above.empty()
           ? SqlIdentifier(column)
           : absl::StrCat("sdb_es_keyword(", SqlIdentifier(column), ", ",
                          ignore_above, ")");
}

std::string EqualitySql(const FieldTypes& fields, std::string_view name,
                        std::string_view literal) {
  const auto it = fields.find(name);
  if (it == fields.end() || it->second.column.empty()) {
    return absl::StrCat(SqlIdentifier(name), " = ", literal);
  }
  const auto& [_, column, ignore_above, format, old_date] = it->second;
  auto sql = absl::StrCat(SqlIdentifier(column), " = ", literal);
  if (!ignore_above.empty()) {
    absl::StrAppend(&sql, " AND sdb_es_keyword(", literal, ", ", ignore_above,
                    ") IS NOT NULL");
  }
  return sql;
}

connector::EsDateFormat ParseFormat(std::string_view format) {
  try {
    return connector::EsDateFormat{format};
  } catch (const irs::SqlException& error) {
    Fail(error.error().errmsg);
  }
}

// A bound of a range or the value of a term on a date field, as SQL literals.
struct DateLiterals {
  std::string first;
  std::string last;
};

DateLiterals DateOf(JsonValue value, const FieldType& field,
                    std::string_view format, bool in_range) {
  simdjson::ondemand::json_type type;
  if (value.type().get(type) != simdjson::SUCCESS) {
    Fail("malformed date");
  }
  std::string text;
  std::optional<connector::EsDate> date;
  if (type == simdjson::ondemand::json_type::string) {
    text = String(value, "date");
    if (field.old_date && format.empty()) {
      const auto literal = SqlLiteral(text);
      return {literal, literal};
    }
  } else if (type == simdjson::ondemand::json_type::number) {
    text = absl::StripTrailingAsciiWhitespace(value.raw_json_token());
  } else {
    Fail("a date must be a string or a number");
  }
  if ((in_range || field.old_date) && format.empty() &&
      type == simdjson::ondemand::json_type::number) {
    format = "epoch_millis";
  } else if (format.empty()) {
    format = field.format;
  }
  date = ParseFormat(format).ReadQuery(text);
  if (!date) {
    Fail(absl::StrCat("failed to parse date field [", text, "] with format [",
                      format.empty() ? connector::kEsDateFormat : format, "]"),
         "parse_exception");
  }
  const auto literal = [](duckdb::timestamp_t instant) {
    return absl::StrCat("TIMESTAMP ",
                        SqlLiteral(duckdb::Timestamp::ToString(instant)));
  };
  return {literal(date->first), literal(date->last)};
}

constexpr std::string_view kMatchNone = "FALSE";

Clause TranslateQuery(JsonValue value, const FieldTypes& fields);

// {"match": {"field": "text"}} or {"field": {"query": "...", "operator":
// "and"|"or"}}. operator=or tokenizes with ANY semantics (ts_tokenize),
// operator=and requires every token (plainto_tsquery); match_phrase is the
// positional ts_phrase.
Clause TranslateMatch(JsonValue value, const FieldTypes& fields, bool phrase) {
  const std::string_view what = phrase ? "match_phrase" : "match";
  auto object = Object(value, what);
  std::string_view field;
  std::string query;
  bool conjunction = false;
  for (auto entry : object) {
    if (!field.empty()) {
      Fail(absl::StrCat("[", what, "] supports exactly one field"));
    }
    field = Key(entry);
    auto body = Value(entry);
    simdjson::ondemand::json_type type;
    if (body.type().get(type) != simdjson::SUCCESS) {
      Fail(absl::StrCat("malformed [", what, "]"));
    }
    if (type == simdjson::ondemand::json_type::string) {
      query = String(body, what);
      continue;
    }
    for (auto param : Object(body, what)) {
      const auto key = Key(param);
      if (key == "query") {
        query = String(Value(param), "query");
      } else if (key == "operator" && !phrase) {
        const auto op = String(Value(param), "match.operator");
        if (op == "and" || op == "AND") {
          conjunction = true;
        } else if (op != "or" && op != "OR") {
          Fail(absl::StrCat("unknown [match] operator [", op, "]"));
        }
      } else {
        Fail(absl::StrCat("[", what, "] parameter [", key,
                          "] is not supported yet"));
      }
    }
  }
  if (field.empty()) {
    Fail(absl::StrCat("[", what, "] requires a field"));
  }
  const auto type = TypeOf(fields, field);
  if (type.data() == nullptr) {
    return {std::string{kMatchNone}, false};
  }
  if (type != "text") {
    // ES analyzes the match needle with the field's analyzer; for keyword
    // (and other exact) fields that is the identity, i.e. equality.
    return {EqualitySql(fields, field, SqlLiteral(query)), false};
  }
  const std::string_view ts_query = phrase        ? "ts_phrase("
                                    : conjunction ? "plainto_tsquery("
                                                  : "ts_tokenize(";
  return {absl::StrCat(SqlIdentifier(field), " @@ ", ts_query,
                       SqlLiteral(query), ")"),
          true};
}

// {"term": {"field": v}} or {"field": {"value": v}}. A term against a text
// field is a single-token lookup in the inverted index (the needle passes
// through the column analyzer, slightly more lenient than ES's unanalyzed
// term); equality scans of multi-KB text bodies are not an option.
Clause TranslateTerm(JsonValue value, const FieldTypes& fields) {
  auto object = Object(value, "term");
  Clause out;
  for (auto entry : object) {
    if (!out.sql.empty()) {
      Fail("[term] supports exactly one field");
    }
    const auto field = Key(entry);
    const auto field_type = TypeOf(fields, field);
    const bool as_text = field_type == "text" || field_type == "keyword";
    auto body = Value(entry);
    simdjson::ondemand::json_type type;
    if (body.type().get(type) != simdjson::SUCCESS) {
      Fail("malformed [term]");
    }
    std::string literal;
    const auto read = [&](JsonValue term) {
      if (field_type != "date") {
        return Scalar(term, field, as_text);
      }
      const auto date = DateOf(term, fields.find(field)->second, {}, false);
      return absl::StrCat(date.first, " AND ", date.last);
    };
    if (type == simdjson::ondemand::json_type::object) {
      for (auto param : Object(body, "term")) {
        const auto key = Key(param);
        if (key != "value") {
          Fail(
            absl::StrCat("[term] parameter [", key, "] is not supported yet"));
        }
        literal = read(Value(param));
      }
      if (literal.empty()) {
        Fail("[term] requires a value");
      }
    } else {
      literal = read(body);
    }
    if (field_type.data() == nullptr) {
      out.sql = kMatchNone;
    } else if (field_type == "date") {
      out.sql =
        absl::StrCat("(", SqlIdentifier(field), " BETWEEN ", literal, ")");
    } else if (field_type == "text") {
      out.sql =
        absl::StrCat(SqlIdentifier(field), " @@ ts_tokenize(", literal, ")");
      out.uses_match = true;
    } else {
      out.sql = EqualitySql(fields, field, literal);
    }
  }
  if (out.sql.empty()) {
    Fail("[term] requires a field");
  }
  return out;
}

// {"range": {"field": {"gte": x, "lt": y, ...}}}
Clause TranslateRange(JsonValue value, const FieldTypes& fields) {
  auto object = Object(value, "range");
  std::string sql;
  bool unmapped = false;
  for (auto entry : object) {
    if (!sql.empty()) {
      Fail("[range] supports exactly one field");
    }
    const auto field = Key(entry);
    const auto field_type = TypeOf(fields, field);
    unmapped = field_type.data() == nullptr;
    const bool as_text = field_type == "text" || field_type == "keyword";
    const auto ident = FieldSql(fields, field);
    std::vector<std::string> parts;
    const bool is_date = field_type == "date";
    auto params = Object(Value(entry), "range");
    std::string format;
    for (auto param : params) {
      if (Key(param) == "format") {
        format = String(Value(param), "format");
      }
    }
    if (params.reset().error() != simdjson::SUCCESS) {
      Fail("malformed [range]");
    }
    for (auto param : params) {
      const auto key = Key(param);
      if (key == "format") {
        continue;
      }
      std::string_view op;
      if (key == "gt") {
        op = " > ";
      } else if (key == "gte") {
        op = " >= ";
      } else if (key == "lt") {
        op = " < ";
      } else if (key == "lte") {
        op = " <= ";
      } else {
        Fail(
          absl::StrCat("[range] parameter [", key, "] is not supported yet"));
      }
      if (is_date) {
        const auto date =
          DateOf(Value(param), fields.find(field)->second, format, true);
        parts.push_back(absl::StrCat(
          ident, op, key == "gt" || key == "lte" ? date.last : date.first));
        continue;
      }
      parts.push_back(
        absl::StrCat(ident, op, Scalar(Value(param), field, as_text)));
    }
    if (parts.empty()) {
      Fail("[range] requires at least one bound");
    }
    sql = absl::StrJoin(parts, " AND ");
  }
  if (sql.empty()) {
    Fail("[range] requires a field");
  }
  if (unmapped) {
    return {std::string{kMatchNone}, false};
  }
  return {std::move(sql), false};
}

// A clause group value is a single query object or an array of them.
std::vector<Clause> TranslateGroup(JsonValue value, const FieldTypes& fields,
                                   std::string_view what) {
  std::vector<Clause> out;
  simdjson::ondemand::json_type type;
  if (value.type().get(type) != simdjson::SUCCESS) {
    Fail(absl::StrCat("malformed [", what, "]"));
  }
  if (type == simdjson::ondemand::json_type::array) {
    simdjson::ondemand::array array;
    if (value.get_array().get(array) != simdjson::SUCCESS) {
      Fail(absl::StrCat("malformed [", what, "]"));
    }
    for (auto element : array) {
      JsonValue item;
      if (element.get(item) != simdjson::SUCCESS) {
        Fail(absl::StrCat("malformed [", what, "]"));
      }
      out.push_back(TranslateQuery(item, fields));
    }
  } else {
    out.push_back(TranslateQuery(value, fields));
  }
  return out;
}

Clause TranslateBool(JsonValue value, const FieldTypes& fields) {
  std::vector<Clause> must;
  std::vector<Clause> must_not;
  std::vector<Clause> should;
  int64_t min_should = -1;
  for (auto entry : Object(value, "bool")) {
    const auto key = Key(entry);
    if (key == "must" || key == "filter") {
      auto group = TranslateGroup(Value(entry), fields, key);
      must.insert(must.end(), std::make_move_iterator(group.begin()),
                  std::make_move_iterator(group.end()));
    } else if (key == "must_not") {
      auto group = TranslateGroup(Value(entry), fields, key);
      must_not.insert(must_not.end(), std::make_move_iterator(group.begin()),
                      std::make_move_iterator(group.end()));
    } else if (key == "should") {
      should = TranslateGroup(Value(entry), fields, key);
    } else if (key == "minimum_should_match") {
      min_should = Int(Value(entry), "minimum_should_match");
      if (min_should != 0 && min_should != 1) {
        Fail("only minimum_should_match 0 or 1 is supported yet");
      }
    } else {
      Fail(absl::StrCat("[bool] parameter [", key, "] is not supported yet"));
    }
  }
  // ES default: should is required only when there is no must/filter.
  if (min_should < 0) {
    min_should = must.empty() ? 1 : 0;
  }

  Clause out;
  std::vector<std::string> parts;
  parts.reserve(must.size() + must_not.size() + (should.empty() ? 0 : 1));
  for (auto& clause : must) {
    out.uses_match |= clause.uses_match;
    parts.push_back(absl::StrCat("(", clause.sql, ")"));
  }
  for (auto& clause : must_not) {
    out.uses_match |= clause.uses_match;
    parts.push_back(absl::StrCat("NOT (", clause.sql, ")"));
  }
  if (!should.empty() && min_should == 1) {
    // The planner claims an OR group all-or-nothing: an OR mixing @@ with a
    // plain predicate would leave the @@ to its runtime stub.
    bool any_match = false;
    bool any_filter = false;
    std::vector<std::string> options;
    options.reserve(should.size());
    for (auto& clause : should) {
      (clause.uses_match ? any_match : any_filter) = true;
      out.uses_match |= clause.uses_match;
      options.push_back(absl::StrCat("(", clause.sql, ")"));
    }
    if (any_match && any_filter) {
      Fail("[should] mixing full-text and filter clauses is not supported yet");
    }
    parts.push_back(absl::StrCat("(", absl::StrJoin(options, " OR "), ")"));
  }
  out.sql = parts.empty() ? "TRUE" : absl::StrJoin(parts, " AND ");
  return out;
}

Clause TranslateQuery(JsonValue value, const FieldTypes& fields) {
  Clause out;
  for (auto entry : Object(value, "query")) {
    if (!out.sql.empty()) {
      Fail("a query must have exactly one clause");
    }
    const auto key = Key(entry);
    if (key == "match_all") {
      Object(Value(entry), "match_all");
      out = {"TRUE", false};
    } else if (key == "match") {
      out = TranslateMatch(Value(entry), fields, /*phrase=*/false);
    } else if (key == "match_phrase") {
      out = TranslateMatch(Value(entry), fields, /*phrase=*/true);
    } else if (key == "term") {
      out = TranslateTerm(Value(entry), fields);
    } else if (key == "range") {
      out = TranslateRange(Value(entry), fields);
    } else if (key == "bool") {
      out = TranslateBool(Value(entry), fields);
    } else {
      Fail(absl::StrCat("query type [", key, "] is not supported yet"));
    }
  }
  if (out.sql.empty()) {
    Fail("a query must have exactly one clause");
  }
  return out;
}

std::string SortableSql(const FieldTypes& fields, std::string_view name) {
  RefuseDisabled(fields, name);
  if (const auto it = fields.find(name);
      it != fields.end() && it->second.type == "text") {
    Fail(absl::StrCat("Fielddata is disabled on [", name,
                      "]. Text fields are not optimised for operations that "
                      "require per-document field data like aggregations and "
                      "sorting. Please use a keyword field instead."));
  }
  return FieldSql(fields, name);
}

void AddSort(std::string_view field, std::string_view order,
             const FieldTypes& fields, SearchRequest& out,
             std::string_view format = {}) {
  if (order != "asc" && order != "desc") {
    Fail(absl::StrCat("unknown sort order [", order, "]"));
  }
  if (field == "_doc") {
    return;
  }
  if (field == "_score") {
    out.sorts_by_score = true;
    out.worst_first |= order == "asc";
    return;
  }
  if (!format.empty()) {
    if (TypeOf(fields, field) != "date") {
      Fail(absl::StrCat("Field [", field, "] does not support custom formats"));
    }
    out.sort_formats.emplace(out.sort_fields.size(), ParseFormat(format));
  }
  const auto& sql = out.sort_fields.emplace_back(SortableSql(fields, field));
  absl::StrAppend(&out.order_by, out.order_by.empty() ? "" : ", ", sql,
                  order == "desc" ? " DESC" : " ASC", " NULLS LAST");
}

std::string_view DefaultOrder(std::string_view field) {
  return field == "_score" ? "desc" : "asc";
}

// "field" | {"field": "desc"} | {"field": {"order": "desc"}}
void TranslateSort(JsonValue value, const FieldTypes& fields,
                   SearchRequest& out) {
  auto add_entry = [&](JsonValue entry) {
    simdjson::ondemand::json_type type;
    if (entry.type().get(type) != simdjson::SUCCESS) {
      Fail("malformed [sort]");
    }
    if (type == simdjson::ondemand::json_type::string) {
      const auto field = String(entry, "sort");
      AddSort(field, DefaultOrder(field), fields, out);
      return;
    }
    for (auto field : Object(entry, "sort")) {
      const auto name = std::string{Key(field)};
      auto body = Value(field);
      simdjson::ondemand::json_type body_type;
      if (body.type().get(body_type) != simdjson::SUCCESS) {
        Fail("malformed [sort]");
      }
      if (body_type == simdjson::ondemand::json_type::string) {
        AddSort(name, String(body, "sort"), fields, out);
        continue;
      }
      std::string order{DefaultOrder(name)};
      std::string format;
      for (auto param : Object(body, "sort")) {
        const auto key = Key(param);
        if (key == "format") {
          format = String(Value(param), "sort.format");
          continue;
        }
        if (key != "order") {
          Fail(
            absl::StrCat("[sort] parameter [", key, "] is not supported yet"));
        }
        order = String(Value(param), "sort.order");
      }
      AddSort(name, order, fields, out, format);
    }
  };

  simdjson::ondemand::json_type type;
  if (value.type().get(type) != simdjson::SUCCESS) {
    Fail("malformed [sort]");
  }
  if (type == simdjson::ondemand::json_type::array) {
    simdjson::ondemand::array array;
    if (value.get_array().get(array) != simdjson::SUCCESS) {
      Fail("malformed [sort]");
    }
    for (auto element : array) {
      JsonValue entry;
      if (element.get(entry) != simdjson::SUCCESS) {
        Fail("malformed [sort]");
      }
      add_entry(entry);
    }
  } else {
    add_entry(value);
  }
}

// ES calendar_interval (long and short forms) -> date_trunc unit.
std::string_view TruncUnit(std::string_view interval) {
  if (interval == "minute" || interval == "1m") {
    return "minute";
  }
  if (interval == "hour" || interval == "1h") {
    return "hour";
  }
  if (interval == "day" || interval == "1d") {
    return "day";
  }
  if (interval == "week" || interval == "1w") {
    return "week";
  }
  if (interval == "month" || interval == "1M") {
    return "month";
  }
  if (interval == "quarter" || interval == "1q") {
    return "quarter";
  }
  if (interval == "year" || interval == "1y") {
    return "year";
  }
  Fail(absl::StrCat("calendar_interval [", interval, "] is not supported yet"));
}

Aggregation TranslateAggregation(std::string_view name, JsonValue value,
                                 const FieldTypes& fields) {
  Aggregation agg;
  agg.name = name;
  bool has_kind = false;
  bool subfield = false;
  for (auto entry : Object(value, "aggs")) {
    const auto key = Key(entry);
    if (key == "aggs" || key == "aggregations") {
      Fail("sub-aggregations are not supported yet");
    }
    if (has_kind) {
      Fail(absl::StrCat("aggregation [", name, "] must have exactly one type"));
    }
    has_kind = true;
    if (key == "terms") {
      agg.kind = Aggregation::Kind::kTerms;
    } else if (key == "date_histogram") {
      agg.kind = Aggregation::Kind::kDateHistogram;
    } else if (key == "min") {
      agg.kind = Aggregation::Kind::kMin;
    } else if (key == "max") {
      agg.kind = Aggregation::Kind::kMax;
    } else if (key == "avg") {
      agg.kind = Aggregation::Kind::kAvg;
    } else if (key == "sum") {
      agg.kind = Aggregation::Kind::kSum;
    } else if (key == "value_count") {
      agg.kind = Aggregation::Kind::kValueCount;
    } else if (key == "cardinality") {
      agg.kind = Aggregation::Kind::kCardinality;
    } else {
      Fail(absl::StrCat("aggregation type [", key, "] is not supported yet"));
    }
    for (auto param : Object(Value(entry), key)) {
      const auto param_key = Key(param);
      if (param_key == "field") {
        const auto field = String(Value(param), "field");
        if (!field.empty()) {
          agg.field = SortableSql(fields, field);
          const auto it = fields.find(field);
          subfield = it != fields.end() && !it->second.column.empty();
          if (it != fields.end()) {
            agg.format = it->second.format;
          }
        }
      } else if (param_key == "calendar_interval" &&
                 agg.kind == Aggregation::Kind::kDateHistogram) {
        agg.interval = TruncUnit(String(Value(param), "calendar_interval"));
      } else if (param_key == "size" && agg.kind == Aggregation::Kind::kTerms) {
        agg.size = Int(Value(param), "size");
        if (agg.size < 0 || agg.size > 10000) {
          Fail("[size] must be between 0 and 10000");
        }
      } else {
        Fail(absl::StrCat("[", key, "] parameter [", param_key,
                          "] is not supported yet"));
      }
    }
  }
  if (!has_kind) {
    Fail(absl::StrCat("aggregation [", name, "] must have exactly one type"));
  }
  if (agg.field.empty()) {
    Fail(absl::StrCat("aggregation [", name, "] requires a field"));
  }
  if (subfield && agg.kind != Aggregation::Kind::kTerms &&
      agg.kind != Aggregation::Kind::kValueCount &&
      agg.kind != Aggregation::Kind::kCardinality) {
    Fail(absl::StrCat("aggregation [", name,
                      "] does not support a field of type [keyword]"));
  }
  if (agg.kind == Aggregation::Kind::kDateHistogram && agg.interval.empty()) {
    Fail(absl::StrCat("aggregation [", name, "] requires calendar_interval"));
  }
  return agg;
}

int64_t UrlInt(const HttpParam& param) {
  int64_t value = 0;
  if (!absl::SimpleAtoi(param.value, &value)) {
    Fail(absl::StrCat("Failed to parse int parameter [", param.name,
                      "] with value [", param.value, "]"));
  }
  return value;
}

void ApplyUrl(std::span<const HttpParam> query, const FieldTypes& fields,
              SearchRequest& out) {
  for (const auto& param : query) {
    if (param.name == "size") {
      out.size = UrlInt(param);
    } else if (param.name == "from") {
      out.from = UrlInt(param);
    } else if (param.name == "explain") {
      out.explain = param.value != "false";
    } else if (param.name == "_source") {
      out.include_source = param.value != "false";
    } else if (param.name == "sort") {
      for (const std::string_view entry : absl::StrSplit(param.value, ',')) {
        const auto colon = entry.rfind(':');
        const auto field = entry.substr(0, colon);
        AddSort(field,
                colon == std::string_view::npos ? DefaultOrder(field)
                                                : entry.substr(colon + 1),
                fields, out);
      }
    }
  }
}

template<typename F>
bool Guarded(HttpResponseWriter& writer, F&& translate) {
  try {
    translate();
    return true;
  } catch (const DslError& e) {
    WriteError(writer, HttpStatus::BadRequest, e.type, e.reason);
    return false;
  } catch (const std::exception& e) {
    WriteError(writer, HttpStatus::BadRequest, "parsing_exception", e.what());
    return false;
  }
}

template<typename F>
bool ParseBody(std::string_view body, HttpResponseWriter& writer, F&& fill) {
  return Guarded(writer, [&] {
    if (body.empty()) {
      return;
    }
    utils::JsonParser json;
    if (json.Parse(body) != simdjson::SUCCESS) {
      Fail("request body must be JSON", "parsing_exception");
    }
    JsonObject object;
    if (json.Document().get_object().get(object) != simdjson::SUCCESS) {
      Fail("request body must be a JSON object", "parsing_exception");
    }
    fill(object);
  });
}

bool ParseQueryBody(std::string_view body, const FieldTypes& fields,
                    SearchRequest& out, HttpResponseWriter& writer,
                    bool required) {
  bool given = false;
  const bool ok = ParseBody(body, writer, [&](JsonObject& object) {
    for (auto entry : object) {
      const auto key = Key(entry);
      if (key != "query") {
        Fail(absl::StrCat("request does not support [", key, "]"),
             "parsing_exception");
      }
      auto clause = TranslateQuery(Value(entry), fields);
      out.where = std::move(clause.sql);
      out.uses_match = clause.uses_match;
      given = true;
    }
  });
  if (!ok) {
    return false;
  }
  if (required && !given) {
    WriteError(writer, HttpStatus::BadRequest,
               "action_request_validation_exception",
               "Validation Failed: 1: query is missing;");
    return false;
  }
  if (out.where == "TRUE") {
    out.where.clear();
  }
  return true;
}

}  // namespace

bool ParseFieldTypes(std::string_view mappings_json, FieldTypes& out) {
  try {
    utils::JsonParser json;
    if (json.Parse(mappings_json) != simdjson::SUCCESS) {
      return false;
    }
    simdjson::ondemand::object root;
    if (json.Document().get_object().get(root) != simdjson::SUCCESS) {
      return false;
    }
    bool old = false;
    for (auto section : root) {
      std::string_view section_key;
      if (section.unescaped_key().get(section_key) != simdjson::SUCCESS) {
        return false;
      }
      old |= section_key == "old";
      if (section_key != "properties") {
        continue;
      }
      simdjson::ondemand::object properties;
      if (section.value().get_object().get(properties) != simdjson::SUCCESS) {
        return false;
      }
      for (auto property : properties) {
        std::string_view name;
        if (property.unescaped_key().get(name) != simdjson::SUCCESS) {
          return false;
        }
        simdjson::ondemand::object body;
        if (property.value().get_object().get(body) != simdjson::SUCCESS) {
          return false;
        }
        for (auto param : body) {
          std::string_view key;
          if (param.unescaped_key().get(key) != simdjson::SUCCESS) {
            return false;
          }
          if (key == "type") {
            std::string_view type;
            if (param.value().get_string().get(type) != simdjson::SUCCESS) {
              return false;
            }
            out[name].type = type;
          } else if (key == "format") {
            out[name].format = std::string_view{param.value().get_string()};
          } else if (key == "ignore_above") {
            auto& field = out[name];
            field.column = name;
            field.ignore_above =
              absl::StrCat(int64_t{param.value().get_int64()});
          } else if (key == "fields") {
            for (auto sub : param.value().get_object()) {
              FieldType alias{.type = "keyword", .column = std::string{name}};
              const auto path =
                absl::StrCat(name, ".", std::string_view{sub.unescaped_key()});
              for (auto option : sub.value().get_object()) {
                if (std::string_view{option.unescaped_key()} ==
                    "ignore_above") {
                  alias.ignore_above =
                    absl::StrCat(int64_t{option.value().get_int64()});
                }
              }
              out.insert_or_assign(path, std::move(alias));
            }
          }
        }
        if (auto& field = out[name];
            old && field.type == "date" &&
            (field.format.empty() ||
             field.format == connector::kEsSlashDateFormat)) {
          field.old_date = true;
          field.format.clear();
        }
      }
    }
  } catch (const std::exception&) {
    return false;
  }
  return true;
}

bool ParseSearchBody(std::string_view body, std::span<const HttpParam> query,
                     const FieldTypes& fields, SearchRequest& out,
                     HttpResponseWriter& writer) {
  const bool ok = ParseBody(body, writer, [&](JsonObject& object) {
    for (auto entry : object) {
      const auto key = Key(entry);
      if (key == "query") {
        // Capture the raw container first (for scroll ids), then translate
        // from the copy: raw_json() consumes the value.
        auto value = Value(entry);
        std::string_view raw;
        if (value.raw_json().get(raw) != simdjson::SUCCESS) {
          Fail("malformed query");
        }
        out.query_raw = raw;
        utils::JsonParser json;
        JsonValue query;
        if (json.Parse(out.query_raw) != simdjson::SUCCESS ||
            json.Document().get_value().get(query) != simdjson::SUCCESS) {
          Fail("malformed query");
        }
        auto clause = TranslateQuery(query, fields);
        out.where = std::move(clause.sql);
        out.uses_match = clause.uses_match;
      } else if (key == "aggs" || key == "aggregations") {
        for (auto agg : Object(Value(entry), key)) {
          out.aggs.push_back(
            TranslateAggregation(Key(agg), Value(agg), fields));
        }
      } else if (key == "size") {
        out.size = Int(Value(entry), "size");
      } else if (key == "from") {
        out.from = Int(Value(entry), "from");
      } else if (key == "sort") {
        TranslateSort(Value(entry), fields, out);
      } else if (key == "_source") {
        bool include = true;
        if (Value(entry).get_bool().get(include) != simdjson::SUCCESS) {
          Fail("only boolean [_source] is supported yet");
        }
        out.include_source = include;
      } else if (key == "track_total_hits") {
        // Totals are exact; the tracking hint has nothing to change.
      } else if (key == "explain") {
        bool explain = false;
        if (Value(entry).get_bool().get(explain) != simdjson::SUCCESS) {
          Fail("[explain] must be a boolean");
        }
        out.explain = explain;
      } else {
        Fail(
          absl::StrCat("request parameter [", key, "] is not supported yet"));
      }
    }
  });
  if (!ok || !Guarded(writer, [&] { ApplyUrl(query, fields, out); })) {
    return false;
  }
  if (out.uses_match && out.sorts_by_score &&
      (out.worst_first || !out.sort_fields.empty())) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               "sorting by [_score] is supported only on its own and in "
               "descending order yet");
    return false;
  }
  if (out.size < 0 || out.from < 0) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               "[size] and [from] must be non-negative");
    return false;
  }
  if (out.from + out.size > kMaxResultWindow) {
    WriteError(
      writer, HttpStatus::BadRequest, "illegal_argument_exception",
      absl::StrCat("Result window is too large, from + size must be less "
                   "than or equal to: [",
                   kMaxResultWindow, "] but was [", out.from + out.size, "]"));
    return false;
  }
  if (out.where == "TRUE") {
    out.where.clear();
  }
  return true;
}

bool TranslateStoredQuery(std::string_view query_json, const FieldTypes& fields,
                          SearchRequest& out, HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    if (query_json.empty()) {
      return;
    }
    utils::JsonParser json;
    JsonValue query;
    if (json.Parse(query_json) != simdjson::SUCCESS ||
        json.Document().get_value().get(query) != simdjson::SUCCESS) {
      Fail("malformed scroll id", "search_context_missing_exception");
    }
    auto clause = TranslateQuery(query, fields);
    if (clause.sql != "TRUE") {
      out.where = std::move(clause.sql);
    }
    out.uses_match = clause.uses_match;
  });
}

bool ParseCountBody(std::string_view body, const FieldTypes& fields,
                    SearchRequest& out, HttpResponseWriter& writer) {
  return ParseQueryBody(body, fields, out, writer, false);
}

bool ParseExplainBody(std::string_view body, const FieldTypes& fields,
                      SearchRequest& out, HttpResponseWriter& writer) {
  return ParseQueryBody(body, fields, out, writer, true);
}

}  // namespace sdb::network::http::es
