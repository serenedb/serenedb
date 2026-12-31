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

#include "server/network/http/es/dsl.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>
#include <simdjson.h>

#include <optional>
#include <ranges>
#include <string_view>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/json/simdjson_sink.hpp"
#include "server/function/table/es.hpp"
#include "server/network/http/common.hpp"
#include "server/network/http/es/common.hpp"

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

enum class FieldKind : uint8_t {
  Unmapped,
  Text,
  Keyword,
  Number,
  Boolean,
  Date,
};

struct Field {
  std::string_view name;
  FieldKind kind = FieldKind::Unmapped;
};

FieldKind KindOf(std::string_view type) {
  if (type == "text") {
    return FieldKind::Text;
  }
  if (type == "keyword") {
    return FieldKind::Keyword;
  }
  if (type == "boolean") {
    return FieldKind::Boolean;
  }
  if (type == "date") {
    return FieldKind::Date;
  }
  return FieldKind::Number;
}

Field FindField(const FieldTypes& fields, std::string_view name) {
  if (name == "_id") {
    return {name, FieldKind::Keyword};
  }
  const auto it = fields.find(name);
  return {name, it == fields.end() ? FieldKind::Unmapped : KindOf(it->second)};
}

struct Operand {
  std::string first;
  std::string last;
};

Operand ExactOperand(std::string literal) {
  return {literal, std::move(literal)};
}

Operand JsonOperand(std::string_view json, const Field& field) {
  const bool as_text =
    field.kind == FieldKind::Text || field.kind == FieldKind::Keyword;
  return ExactOperand(as_text ? duckdb::SQLString::ToString(json)
                              : std::string{json});
}

Operand DateOperand(const std::optional<connector::EsDate>& date,
                    const Field& field) {
  if (!date) {
    Fail(absl::StrCat("failed to parse date field [", field.name, "]"),
         "parsing_exception");
  }
  const auto literal = [](duckdb::timestamp_t value) {
    return absl::StrCat("TIMESTAMP ", duckdb::SQLString::ToString(
                                        duckdb::Timestamp::ToString(value)));
  };
  return {literal(date->first), literal(date->last)};
}

Operand TextOperand(std::string_view text, const Field& field) {
  if (field.kind == FieldKind::Date) {
    return DateOperand(connector::EsDateFromText(text), field);
  }
  if (field.kind == FieldKind::Number) {
    const auto number = absl::StripAsciiWhitespace(text);
    if (duckdb::TextParse::DecimalSyntax(number.data(), number.size(), '.')) {
      return ExactOperand(std::string{number});
    }
  }
  return ExactOperand(duckdb::SQLString::ToString(text));
}

Operand NumberOperand(JsonValue value, const Field& field) {
  const auto token = absl::StripTrailingAsciiWhitespace(value.raw_json_token());
  if (field.kind == FieldKind::Date) {
    int64_t ms = 0;
    if (value.get_int64().get(ms) != simdjson::SUCCESS) {
      return DateOperand(std::nullopt, field);
    }
    return DateOperand(connector::EsDateFromEpochMs(ms), field);
  }
  if (value.get_number().error() != simdjson::SUCCESS &&
      !IsJsonInteger(token)) {
    Fail(absl::StrCat("malformed number for [", field.name, "]"),
         "parsing_exception");
  }
  return JsonOperand(token, field);
}

Operand ReadOperand(JsonValue value, const Field& field) {
  simdjson::ondemand::json_type type;
  if (value.type().get(type) != simdjson::SUCCESS) {
    Fail(absl::StrCat("malformed value for [", field.name, "]"));
  }
  switch (type) {
    case simdjson::ondemand::json_type::string:
      return TextOperand(String(value, field.name), field);
    case simdjson::ondemand::json_type::number:
      return NumberOperand(value, field);
    case simdjson::ondemand::json_type::boolean: {
      bool v = false;
      if (value.get_bool().get(v) != simdjson::SUCCESS) {
        Fail(absl::StrCat("malformed value for [", field.name, "]"));
      }
      return JsonOperand(v ? "true" : "false", field);
    }
    default:
      Fail(absl::StrCat("[", field.name,
                        "] must be a string, a number or a boolean"));
  }
}

struct Clause {
  std::string sql;
  bool uses_match = false;
};

struct Scope {
  const FieldTypes& fields;
  bool negated = false;
};

constexpr std::string_view kMatchNone = "FALSE";

Clause FieldClause(const Scope& scope, const Field& field, std::string sql,
                   bool uses_match) {
  if (field.kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}, false};
  }
  if (scope.negated) {
    absl::StrAppend(&sql, " AND ",
                    duckdb::SQLQuotedIdentifier::ToString(field.name),
                    " IS NOT NULL");
  }
  return {std::move(sql), uses_match};
}

Clause EqualityClause(const Scope& scope, const Field& field,
                      const Operand& value, std::string_view ts_query) {
  const auto name = duckdb::SQLQuotedIdentifier::ToString(field.name);
  if (field.kind == FieldKind::Text) {
    return FieldClause(
      scope, field, absl::StrCat(name, " @@ ", ts_query, "(", value.first, ")"),
      /*uses_match=*/true);
  }
  return FieldClause(
    scope, field,
    value.first == value.last
      ? absl::StrCat(name, " = ", value.first)
      : absl::StrCat(name, " BETWEEN ", value.first, " AND ", value.last),
    /*uses_match=*/false);
}

Clause TranslateQuery(JsonValue value, const Scope& scope);

// {"match": {"field": "text"}} or {"field": {"query": "...", "operator":
// "and"|"or"}}. operator=or tokenizes with ANY semantics (ts_tokenize),
// operator=and requires every token (plainto_tsquery); match_phrase is the
// positional ts_phrase.
Clause TranslateMatch(JsonValue value, const Scope& scope, bool phrase) {
  const std::string_view what = phrase ? "match_phrase" : "match";
  Field field;
  std::optional<Operand> query;
  bool conjunction = false;
  for (auto entry : Object(value, what)) {
    if (query) {
      Fail(absl::StrCat("[", what, "] supports exactly one field"));
    }
    field = FindField(scope.fields, Key(entry));
    auto body = Value(entry);
    simdjson::ondemand::json_type type;
    if (body.type().get(type) != simdjson::SUCCESS) {
      Fail(absl::StrCat("malformed [", what, "]"));
    }
    if (type != simdjson::ondemand::json_type::object) {
      query = ReadOperand(body, field);
      continue;
    }
    for (auto param : Object(body, what)) {
      const auto key = Key(param);
      if (key == "query") {
        query = ReadOperand(Value(param), field);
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
    if (!query) {
      Fail(absl::StrCat("[", what, "] requires a query"));
    }
  }
  if (!query) {
    Fail(absl::StrCat("[", what, "] requires a field"));
  }
  return EqualityClause(scope, field, *query,
                        phrase        ? "ts_phrase"
                        : conjunction ? "plainto_tsquery"
                                      : "ts_tokenize");
}

// {"term": {"field": v}} or {"field": {"value": v}}. A term against a text
// field is a single-token lookup in the inverted index (the needle passes
// through the column analyzer, slightly more lenient than ES's unanalyzed
// term); equality scans of multi-KB text bodies are not an option.
Clause TranslateTerm(JsonValue value, const Scope& scope) {
  Field field;
  std::optional<Operand> term;
  for (auto entry : Object(value, "term")) {
    if (term) {
      Fail("[term] supports exactly one field");
    }
    field = FindField(scope.fields, Key(entry));
    auto body = Value(entry);
    simdjson::ondemand::json_type type;
    if (body.type().get(type) != simdjson::SUCCESS) {
      Fail("malformed [term]");
    }
    if (type != simdjson::ondemand::json_type::object) {
      term = ReadOperand(body, field);
      continue;
    }
    for (auto param : Object(body, "term")) {
      const auto key = Key(param);
      if (key != "value") {
        Fail(absl::StrCat("[term] parameter [", key, "] is not supported yet"));
      }
      term = ReadOperand(Value(param), field);
    }
    if (!term) {
      Fail("[term] requires a value");
    }
  }
  if (!term) {
    Fail("[term] requires a field");
  }
  return EqualityClause(scope, field, *term, "ts_tokenize");
}

// {"range": {"field": {"gte": x, "lt": y, ...}}}
Clause TranslateRange(JsonValue value, const Scope& scope) {
  Field field;
  std::vector<std::string> bounds;
  for (auto entry : Object(value, "range")) {
    if (!bounds.empty()) {
      Fail("[range] supports exactly one field");
    }
    field = FindField(scope.fields, Key(entry));
    const auto name = duckdb::SQLQuotedIdentifier::ToString(field.name);
    for (auto param : Object(Value(entry), "range")) {
      const auto key = Key(param);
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
      const auto operand = ReadOperand(Value(param), field);
      const bool whole = key == "gt" || key == "lte";
      bounds.push_back(
        absl::StrCat(name, op, whole ? operand.last : operand.first));
    }
    if (bounds.empty()) {
      Fail("[range] requires at least one bound");
    }
  }
  if (bounds.empty()) {
    Fail("[range] requires a field");
  }
  return FieldClause(scope, field, absl::StrJoin(bounds, " AND "),
                     /*uses_match=*/false);
}

// A clause group value is a single query object or an array of them.
std::vector<Clause> TranslateGroup(JsonValue value, const Scope& scope,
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
      out.push_back(TranslateQuery(item, scope));
    }
  } else {
    out.push_back(TranslateQuery(value, scope));
  }
  return out;
}

Clause TranslateBool(JsonValue value, const Scope& scope) {
  std::vector<Clause> must;
  std::vector<Clause> must_not;
  std::vector<Clause> should;
  int64_t min_should = 0;
  for (auto entry : Object(value, "bool")) {
    const auto key = Key(entry);
    if (key == "must" || key == "filter") {
      auto group = TranslateGroup(Value(entry), scope, key);
      must.append_range(std::views::as_rvalue(group));
    } else if (key == "must_not") {
      auto group = TranslateGroup(Value(entry),
                                  Scope{scope.fields, /*negated=*/true}, key);
      must_not.append_range(std::views::as_rvalue(group));
    } else if (key == "should") {
      should = TranslateGroup(Value(entry), scope, key);
    } else if (key == "minimum_should_match") {
      min_should = Int(Value(entry), "minimum_should_match");
      if (min_should != 0 && min_should != 1) {
        Fail("only minimum_should_match 0 or 1 is supported yet");
      }
    } else {
      Fail(absl::StrCat("[bool] parameter [", key, "] is not supported yet"));
    }
  }
  if (must.empty()) {
    min_should = 1;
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
      if (clause.sql == kMatchNone) {
        continue;
      }
      (clause.uses_match ? any_match : any_filter) = true;
      out.uses_match |= clause.uses_match;
      options.push_back(absl::StrCat("(", clause.sql, ")"));
    }
    if (any_match && any_filter) {
      Fail("[should] mixing full-text and filter clauses is not supported yet");
    }
    parts.push_back(options.empty()
                      ? std::string{kMatchNone}
                      : absl::StrCat("(", absl::StrJoin(options, " OR "), ")"));
  }
  out.sql = parts.empty() ? "TRUE" : absl::StrJoin(parts, " AND ");
  return out;
}

Clause TranslateQuery(JsonValue value, const Scope& scope) {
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
      out = TranslateMatch(Value(entry), scope, /*phrase=*/false);
    } else if (key == "match_phrase") {
      out = TranslateMatch(Value(entry), scope, /*phrase=*/true);
    } else if (key == "term") {
      out = TranslateTerm(Value(entry), scope);
    } else if (key == "range") {
      out = TranslateRange(Value(entry), scope);
    } else if (key == "bool") {
      out = TranslateBool(Value(entry), scope);
    } else {
      Fail(absl::StrCat("query type [", key, "] is not supported yet"));
    }
  }
  if (out.sql.empty()) {
    Fail("a query must have exactly one clause");
  }
  return out;
}

// "field" | {"field": "desc"} | {"field": {"order": "desc"}}; _score and
// _doc orders are no-ops here (scores are constant).
void TranslateSort(JsonValue value, SearchRequest& out) {
  auto add = [&](std::string_view field, std::string_view order) {
    if (field == "_score" || field == "_doc") {
      return;
    }
    if (order != "asc" && order != "desc") {
      Fail(absl::StrCat("unknown sort order [", order, "]"));
    }
    absl::StrAppend(&out.order_by, out.order_by.empty() ? "" : ", ",
                    duckdb::SQLQuotedIdentifier::ToString(field),
                    order == "desc" ? " DESC" : " ASC", " NULLS LAST");
    out.sort_fields.emplace_back(field);
  };
  auto add_entry = [&](JsonValue entry) {
    simdjson::ondemand::json_type type;
    if (entry.type().get(type) != simdjson::SUCCESS) {
      Fail("malformed [sort]");
    }
    if (type == simdjson::ondemand::json_type::string) {
      add(String(entry, "sort"), "asc");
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
        add(name, String(body, "sort"));
        continue;
      }
      std::string order = "asc";
      for (auto param : Object(body, "sort")) {
        const auto key = Key(param);
        if (key != "order") {
          Fail(
            absl::StrCat("[sort] parameter [", key, "] is not supported yet"));
        }
        order = String(Value(param), "sort.order");
      }
      add(name, order);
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

Aggregation TranslateAggregation(std::string_view name, JsonValue value) {
  Aggregation agg;
  agg.name = name;
  bool has_kind = false;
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
        agg.field = String(Value(param), "field");
      } else if (param_key == "calendar_interval" &&
                 agg.kind == Aggregation::Kind::kDateHistogram) {
        agg.interval = TruncUnit(String(Value(param), "calendar_interval"));
      } else if (param_key == "size" && agg.kind == Aggregation::Kind::kTerms) {
        agg.size = Int(Value(param), "size");
        if (agg.size < 1) {
          Fail(absl::StrCat("[size] must be greater than 0. Found [", agg.size,
                            "] in [", name, "]"));
        }
        if (agg.size > 10000) {
          Fail("[size] must be at most 10000");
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
  if (agg.kind == Aggregation::Kind::kDateHistogram && agg.interval.empty()) {
    Fail(absl::StrCat("aggregation [", name, "] requires calendar_interval"));
  }
  return agg;
}

template<typename F>
bool ParseBody(std::string_view body, HttpResponseWriter& writer, F&& fill) {
  try {
    if (!body.empty()) {
      utils::JsonParser json;
      if (json.Parse(body) != simdjson::SUCCESS) {
        Fail("request body must be JSON", "parsing_exception");
      }
      JsonObject object;
      if (json.Document().get_object().get(object) != simdjson::SUCCESS) {
        Fail("request body must be a JSON object", "parsing_exception");
      }
      fill(object);
    }
    return true;
  } catch (const DslError& e) {
    WriteError(writer, HttpStatus::BadRequest, e.type, e.reason);
    return false;
  } catch (const irs::SqlError& e) {
    WriteError(writer, HttpStatus::BadRequest, "parsing_exception",
               e.Message());
    return false;
  }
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
      auto clause = TranslateQuery(Value(entry), Scope{fields});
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
    for (auto section : root) {
      std::string_view section_key;
      if (section.unescaped_key().get(section_key) != simdjson::SUCCESS) {
        return false;
      }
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
            out.emplace(name, type);
          }
        }
      }
    }
  } catch (const irs::SqlError&) {
    return false;
  }
  return true;
}

bool ParseSearchBody(std::string_view body, const FieldTypes& fields,
                     SearchRequest& out, HttpResponseWriter& writer) {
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
        auto clause = TranslateQuery(query, Scope{fields});
        out.where = std::move(clause.sql);
        out.uses_match = clause.uses_match;
      } else if (key == "aggs" || key == "aggregations") {
        for (auto agg : Object(Value(entry), key)) {
          out.aggs.push_back(TranslateAggregation(Key(agg), Value(agg)));
        }
      } else if (key == "size") {
        out.size = Int(Value(entry), "size");
      } else if (key == "from") {
        out.from = Int(Value(entry), "from");
      } else if (key == "sort") {
        TranslateSort(Value(entry), out);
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
  if (!ok) {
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
  if (query_json.empty()) {
    return true;
  }
  try {
    utils::JsonParser json;
    JsonValue query;
    if (json.Parse(query_json) != simdjson::SUCCESS ||
        json.Document().get_value().get(query) != simdjson::SUCCESS) {
      Fail("malformed scroll id", "search_context_missing_exception");
    }
    auto clause = TranslateQuery(query, Scope{fields});
    if (clause.sql != "TRUE") {
      out.where = std::move(clause.sql);
    }
    out.uses_match = clause.uses_match;
    return true;
  } catch (const DslError& e) {
    WriteError(writer, HttpStatus::BadRequest, e.type, e.reason);
    return false;
  } catch (const irs::SqlError& e) {
    WriteError(writer, HttpStatus::BadRequest, "parsing_exception",
               e.Message());
    return false;
  }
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
