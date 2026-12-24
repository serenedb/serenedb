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
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>

#include <cmath>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/icu/text/text_normalizer.hpp>
#include <optional>
#include <span>
#include <string_view>

#include "connector/functions/es_doc.h"
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "network/http/es/indices.h"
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
  std::string_view type;
  std::string reason;
};

[[noreturn]] void Fail(std::string_view reason,
                       std::string_view type = "illegal_argument_exception") {
  throw DslError{type, std::string{reason}};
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

bool Bool(JsonValue value, std::string_view what) {
  bool v = false;
  if (value.get_bool().get(v) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be a boolean"));
  }
  return v;
}

int64_t Int(JsonValue value, std::string_view what) {
  int64_t v = 0;
  if (value.get_int64().get(v) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be an integer"));
  }
  return v;
}

simdjson::ondemand::json_type Type(JsonValue& value, std::string_view what) {
  simdjson::ondemand::json_type type;
  if (value.type().get(type) != simdjson::SUCCESS) {
    Fail(absl::StrCat("malformed [", what, "]"));
  }
  return type;
}

[[noreturn]] void FailToken(JsonValue value, std::string_view key) {
  const auto token = [&] -> std::string_view {
    switch (Type(value, key)) {
      case simdjson::ondemand::json_type::object:
        return "START_OBJECT";
      case simdjson::ondemand::json_type::array:
        return "START_ARRAY";
      case simdjson::ondemand::json_type::string:
        return "VALUE_STRING";
      case simdjson::ondemand::json_type::number:
        return "VALUE_NUMBER";
      case simdjson::ondemand::json_type::boolean:
        return "VALUE_BOOLEAN";
      default:
        return "VALUE_NULL";
    }
  }();
  Fail(absl::StrCat("Unknown key for a ", token, " in [", key, "]."),
       "parsing_exception");
}

std::string Text(JsonValue value, std::string_view what) {
  switch (Type(value, what)) {
    case simdjson::ondemand::json_type::string:
      return String(value, what);
    case simdjson::ondemand::json_type::number:
    case simdjson::ondemand::json_type::boolean:
      return std::string{
        absl::StripTrailingAsciiWhitespace(value.raw_json_token())};
    default:
      Fail(
        absl::StrCat("[", what, "] must be a string, a number or a boolean"));
  }
}

template<typename F>
void ForEachElement(JsonValue value, std::string_view what, F&& f) {
  simdjson::ondemand::array array;
  if (value.get_array().get(array) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be an array"));
  }
  for (auto element : array) {
    JsonValue item;
    if (element.get(item) != simdjson::SUCCESS) {
      Fail(absl::StrCat("malformed [", what, "]"));
    }
    f(item);
  }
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
  std::string_view type;
  std::string column;  // as it is stored
  std::string sql;     // without the values an ignore_above ignores
  std::string_view ignore_above;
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
  Field field{.name = name, .column = SqlIdentifier(name)};
  if (name == "_id") {
    field.type = "keyword";
  } else if (const auto it = fields.find(name); it != fields.end()) {
    field.type = it->second.type;
    field.ignore_above = it->second.ignore_above;
    if (!it->second.column.empty()) {
      field.column = SqlIdentifier(it->second.column);
    }
  }
  if (!field.type.empty()) {
    field.kind = KindOf(field.type);
  }
  field.sql = field.ignore_above.empty()
                ? field.column
                : absl::StrCat("sdb_es_keyword(", field.column, ", ",
                               field.ignore_above, ")");
  return field;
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
  return ExactOperand(as_text ? SqlLiteral(json) : std::string{json});
}

Operand DateOperand(const std::optional<connector::EsDate>& date,
                    const Field& field) {
  if (!date) {
    Fail(absl::StrCat("failed to parse date field [", field.name, "]"),
         "parsing_exception");
  }
  const auto literal = [](duckdb::timestamp_t value) {
    return absl::StrCat("TIMESTAMP ",
                        SqlLiteral(duckdb::Timestamp::ToString(value)));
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
    if (double value = 0; !absl::SimpleAtod(number, &value)) {
      Fail(absl::StrCat("failed to create query: For input string: \"", text,
                        "\""),
           "query_shard_exception");
    }
  }
  if (field.kind == FieldKind::Boolean) {
    if (text.empty()) {
      return JsonOperand("false", field);
    }
    if (text == "true" || text == "false") {
      return JsonOperand(text, field);
    }
    Fail(absl::StrCat("failed to create query: Can't parse boolean value [",
                      text, "], expected [true] or [false]"),
         "query_shard_exception");
  }
  return ExactOperand(SqlLiteral(text));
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
  switch (Type(value, field.name)) {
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
  bool uses_filter = false;
};

struct Scope {
  const FieldTypes& fields;
  bool negated = false;
  // An odd number of must_not around the clause: there AND works like OR.
  bool inverted = false;
};

// Elasticsearch's BM25 keeps the factor k1 + 1 that Lucene and we leave out.
constexpr std::string_view kScoreFactor = "2.2";

Clause FieldClause(const Scope& scope, const Field& field, std::string sql,
                   bool uses_match) {
  if (field.kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}, false};
  }
  if (scope.negated) {
    absl::StrAppend(&sql, " AND ", field.sql, " IS NOT NULL");
  }
  return {std::move(sql), uses_match};
}

// An ignored value has to miss: the column is compared as it is, so that the
// scan can use the comparison, and the literal is what gets checked.
std::string EqualitySql(const Field& field, const std::string& literal) {
  auto sql = absl::StrCat(field.column, " = ", literal);
  if (!field.ignore_above.empty()) {
    absl::StrAppend(&sql, " AND sdb_es_keyword(", literal, ", ",
                    field.ignore_above, ") IS NOT NULL");
  }
  return sql;
}

Clause EqualityClause(const Scope& scope, const Field& field,
                      const Operand& value, std::string_view ts_query) {
  if (field.kind == FieldKind::Text) {
    return FieldClause(
      scope, field,
      absl::StrCat("(", field.sql, " @@ ", ts_query, "(", value.first,
                   "))::boost(", kScoreFactor, ")"),
      /*uses_match=*/true);
  }
  return FieldClause(
    scope, field,
    value.first == value.last
      ? EqualitySql(field, value.first)
      : absl::StrCat(field.sql, " BETWEEN ", value.first, " AND ", value.last),
    /*uses_match=*/false);
}

Clause TranslateQuery(JsonValue value, const Scope& scope);

template<typename F>
Field ReadFieldClause(JsonValue value, std::string_view what,
                      std::string_view shorthand, const Scope& scope,
                      F&& read) {
  std::optional<Field> field;
  for (auto entry : Object(value, what)) {
    if (field) {
      Fail(absl::StrCat("[", what, "] supports exactly one field"));
    }
    field = FindField(scope.fields, Key(entry));
    auto body = Value(entry);
    if (Type(body, what) != simdjson::ondemand::json_type::object) {
      read(*field, shorthand, body);
      continue;
    }
    for (auto param : Object(body, what)) {
      const auto key = Key(param);
      if (!read(*field, key, Value(param))) {
        Fail(absl::StrCat("[", what, "] parameter [", key,
                          "] is not supported yet"));
      }
    }
  }
  if (!field) {
    Fail(absl::StrCat("[", what, "] requires a field"));
  }
  return *field;
}

bool IsConjunction(JsonValue value) {
  const auto op = absl::AsciiStrToLower(String(value, "operator"));
  if (op != "and" && op != "or") {
    Fail(absl::StrCat("unknown operator [", op, "]"));
  }
  return op == "and";
}

// {"match": {"field": "text"}} or {"field": {"query": "...", "operator":
// "and"|"or"}}. operator=or tokenizes with ANY semantics (ts_tokenize),
// operator=and requires every token (plainto_tsquery); match_phrase is the
// positional ts_phrase.
Clause TranslateMatch(JsonValue value, const Scope& scope, bool phrase) {
  const std::string_view what = phrase ? "match_phrase" : "match";
  std::optional<Operand> query;
  bool conjunction = false;
  const auto field = ReadFieldClause(
    value, what, "query", scope,
    [&](const Field& field, std::string_view key, JsonValue param) {
      if (key == "query") {
        query = ReadOperand(param, field);
      } else if (key == "operator" && !phrase) {
        conjunction = IsConjunction(param);
      } else {
        return false;
      }
      return true;
    });
  if (!query) {
    Fail(absl::StrCat("[", what, "] requires a query"));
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
  std::optional<Operand> term;
  const auto field = ReadFieldClause(
    value, "term", "value", scope,
    [&](const Field& field, std::string_view key, JsonValue param) {
      if (key != "value") {
        return false;
      }
      term = ReadOperand(param, field);
      return true;
    });
  if (!term) {
    Fail("[term] requires a value");
  }
  return EqualityClause(scope, field, *term, "ts_tokenize");
}

constexpr size_t kMaxTerms = 65536;

// A term as the index has it, for clauses that do not analyze it: the analyzer
// of text fields folds accents.
std::string TermLiteral(std::string_view term) {
  if (absl::c_all_of(term, absl::ascii_isascii)) {
    return SqlLiteral(term);
  }
  using duckdb::text::Normalizer;
  std::string folded;
  folded.resize_and_overwrite(
    Normalizer::StripMarksBound(term.size()),
    [&](char* out, size_t) { return Normalizer::StripMarks(term, out); });
  return SqlLiteral(folded);
}

std::string AnyOf(const Field& field, std::span<const Operand> values) {
  std::vector<std::string_view> exact;
  std::vector<std::string> options;
  for (const auto& value : values) {
    if (value.first == value.last) {
      exact.push_back(value.first);
    } else {
      options.push_back(
        absl::StrCat(field.sql, " BETWEEN ", value.first, " AND ", value.last));
    }
  }
  if (!exact.empty()) {
    options.push_back(
      absl::StrCat(field.column, " IN (", absl::StrJoin(exact, ", "), ")",
                   field.ignore_above.empty()
                     ? ""
                     : absl::StrCat(" AND ", field.sql, " IS NOT NULL")));
  }
  return absl::StrCat("(", absl::StrJoin(options, " OR "), ")");
}

Clause TranslateTerms(JsonValue value, const Scope& scope) {
  std::optional<Field> field;
  std::vector<Operand> terms;
  for (auto entry : Object(value, "terms")) {
    const auto key = Key(entry);
    auto body = Value(entry);
    const auto type = Type(body, "terms");
    if (type == simdjson::ondemand::json_type::object) {
      Fail("[terms] lookup in another document is not supported yet");
    }
    if (type != simdjson::ondemand::json_type::array) {
      Fail(absl::StrCat("[terms] query does not support [", key, "]"),
           "parsing_exception");
    }
    if (field) {
      Fail("[terms] query does not support multiple fields",
           "parsing_exception");
    }
    field = FindField(scope.fields, key);
    ForEachElement(body, "terms", [&](JsonValue term) {
      terms.push_back(field->kind == FieldKind::Text
                        ? ExactOperand(TermLiteral(Text(term, "terms")))
                        : ReadOperand(term, *field));
    });
  }
  if (!field) {
    Fail("[terms] requires a field", "parsing_exception");
  }
  if (terms.size() > kMaxTerms) {
    Fail(absl::StrCat("The number of terms [", terms.size(),
                      "] used in the Terms Query request has exceeded the "
                      "allowed maximum of [",
                      kMaxTerms, "]"));
  }
  if (terms.empty()) {
    return {std::string{kMatchNone}};
  }
  absl::c_sort(terms, [](const Operand& a, const Operand& b) {
    return a.first < b.first;
  });
  terms.erase(std::unique(terms.begin(), terms.end(),
                          [](const Operand& a, const Operand& b) {
                            return a.first == b.first && a.last == b.last;
                          }),
              terms.end());
  if (field->kind != FieldKind::Text) {
    return FieldClause(scope, *field, AnyOf(*field, terms),
                       /*uses_match=*/false);
  }
  const auto list =
    absl::StrJoin(terms, ", ", [](std::string* out, const Operand& term) {
      absl::StrAppend(out, term.first);
    });
  return FieldClause(
    scope, *field,
    absl::StrCat("(", field->sql, " @@ ts_any(ts_tokenize([", list,
                 "], 'keyword')))",
                 scope.negated || terms.size() == 1 ? "" : "::merge('max')",
                 scope.negated ? "" : "::score('constant(1)')"),
    /*uses_match=*/true);
}

Clause TranslateExists(JsonValue value, const Scope& scope) {
  std::string name;
  for (auto param : Object(value, "exists")) {
    const auto key = Key(param);
    if (key != "field") {
      Fail(absl::StrCat("[exists] parameter [", key, "] is not supported yet"),
           "parsing_exception");
    }
    name = Text(Value(param), "exists.field");
  }
  if (name.empty()) {
    Fail("[exists] must be provided with a [field]", "parsing_exception");
  }
  if (name == "_id") {
    return {"TRUE"};
  }
  if (name.front() == '_' || absl::StrContains(name, '*')) {
    Fail(absl::StrCat("[exists] on [", name, "] is not supported yet"));
  }
  const auto field = FindField(scope.fields, name);
  if (field.kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}};
  }
  return {absl::StrCat(field.sql, " IS NOT NULL")};
}

Clause TranslateIds(JsonValue value) {
  std::vector<std::string> ids;
  const auto add = [&](JsonValue id) {
    const auto text = Text(id, "ids.values");
    if (text.empty()) {
      Fail("Ids can't be empty");
    }
    ids.push_back(SqlLiteral(text));
  };
  for (auto param : Object(value, "ids")) {
    const auto key = Key(param);
    if (key != "values") {
      Fail(absl::StrCat("[ids] parameter [", key, "] is not supported yet"),
           "parsing_exception");
    }
    auto values = Value(param);
    if (Type(values, "ids.values") == simdjson::ondemand::json_type::string) {
      add(values);
    } else {
      ForEachElement(values, "ids.values", add);
    }
  }
  if (ids.empty()) {
    return {std::string{kMatchNone}};
  }
  return {absl::StrCat("\"_id\" IN (", absl::StrJoin(ids, ", "), ")")};
}

struct PatternSyntax {
  std::string_view any_run;
  std::string_view any_one;
  std::string (*literal)(char c);
  // Around an escaped character, whose case counts in any case, as in
  // Elasticsearch.
  std::string_view escaped_begin;
  std::string_view escaped_end;
};

std::string EscapeLike(char c) {
  return c == '%' || c == '_' || c == '\\' ? std::string{'\\', c}
                                           : std::string(1, c);
}

std::string EscapeRegexp(char c) {
  return absl::ascii_ispunct(c) && c != '_' ? std::string{'\\', c}
                                            : std::string(1, c);
}

constexpr PatternSyntax kLike{"%", "_", EscapeLike, "", ""};
constexpr PatternSyntax kRegexp{".*", ".", EscapeRegexp, "(?-i:", ")"};

std::string ConvertPattern(std::string_view pattern, bool wildcard,
                           const PatternSyntax& syntax) {
  std::string out;
  for (size_t i = 0; i < pattern.size(); ++i) {
    if (wildcard && pattern[i] == '*') {
      out += syntax.any_run;
    } else if (wildcard && pattern[i] == '?') {
      out += syntax.any_one;
    } else {
      const bool escaped =
        wildcard && pattern[i] == '\\' && i + 1 < pattern.size();
      if (!escaped) {
        out += syntax.literal(pattern[i]);
        continue;
      }
      out += syntax.escaped_begin;
      do {
        out += syntax.literal(pattern[++i]);
      } while (i + 1 < pattern.size() &&
               (static_cast<uint8_t>(pattern[i + 1]) & 0xC0) == 0x80);
      out += syntax.escaped_end;
    }
  }
  if (!wildcard) {
    out += syntax.any_run;
  }
  return out;
}

Clause TranslatePattern(JsonValue value, const Scope& scope, bool wildcard) {
  const std::string_view what = wildcard ? "wildcard" : "prefix";
  std::optional<std::string> pattern;
  bool any_case = false;
  const auto field =
    ReadFieldClause(value, what, "value", scope,
                    [&](const Field&, std::string_view key, JsonValue param) {
                      if (key == "value" || (wildcard && key == "wildcard")) {
                        pattern = Text(param, what);
                      } else if (key == "case_insensitive") {
                        any_case = Bool(param, key);
                      } else {
                        return false;
                      }
                      return true;
                    });
  if (!pattern) {
    Fail(absl::StrCat("[", what, "] requires a value"));
  }
  if (field.kind == FieldKind::Unmapped || (wildcard && pattern->empty())) {
    return {std::string{kMatchNone}};
  }
  const bool text = field.kind == FieldKind::Text;
  if (field.name == "_id" || (!text && field.kind != FieldKind::Keyword)) {
    Fail(absl::StrCat("Can only use ", what,
                      " queries on keyword, text and wildcard fields - not on "
                      "[",
                      field.name, "] which is of type [",
                      field.name == "_id" ? field.name : field.type, "]"),
         "query_shard_exception");
  }
  const auto& name = field.sql;
  const auto literal = (text ? TermLiteral : SqlLiteral)(
    any_case
      ? absl::StrCat("(?is)", ConvertPattern(*pattern, wildcard, kRegexp))
    : wildcard ? ConvertPattern(*pattern, wildcard, kLike)
               : *pattern);
  if (text) {
    return FieldClause(scope, field,
                       absl::StrCat(name, " @@ ",
                                    any_case   ? "ts_regexp("
                                    : wildcard ? "ts_like("
                                               : "ts_starts_with(",
                                    literal, ")"),
                       /*uses_match=*/true);
  }
  return FieldClause(
    scope, field,
    any_case   ? absl::StrCat("regexp_full_match(", name, ", ", literal, ")")
    : wildcard ? absl::StrCat(name, " LIKE ", literal)
               : absl::StrCat("starts_with(", name, ", ", literal, ")"),
    /*uses_match=*/false);
}

struct MatchField {
  std::string name;
  std::string boost;
};

MatchField ReadMatchField(std::string_view text) {
  const auto caret = text.rfind('^');
  if (caret == std::string_view::npos) {
    return {std::string{text}, {}};
  }
  const auto boost = text.substr(caret + 1);
  float factor = 0;
  const auto* const end = boost.data() + boost.size();
  const auto [ptr, ec] = fast_float::from_chars(boost.data(), end, factor);
  if (ec != std::errc{} || ptr != end || !(factor >= 0) ||
      !std::isfinite(factor)) {
    Fail(absl::StrCat("malformed boost in [", text, "]"));
  }
  return {std::string{text.substr(0, caret)}, std::string{boost}};
}

Clause TranslateMultiMatch(JsonValue value, const Scope& scope) {
  std::optional<std::string> query;
  std::vector<MatchField> fields;
  bool best = true;
  bool conjunction = false;
  const auto add = [&](JsonValue item) {
    auto field = ReadMatchField(String(item, "multi_match.fields"));
    if (absl::StrContains(field.name, '*')) {
      Fail(absl::StrCat("[multi_match] on fields [", field.name,
                        "] is not supported yet"));
    }
    const auto it = absl::c_find_if(
      fields, [&](const auto& other) { return other.name == field.name; });
    if (it == fields.end()) {
      fields.push_back(std::move(field));
    } else {
      *it = std::move(field);
    }
  };
  for (auto param : Object(value, "multi_match")) {
    const auto key = Key(param);
    auto body = Value(param);
    if (key == "query") {
      query = Text(body, "multi_match.query");
    } else if (key == "fields") {
      if (Type(body, "multi_match.fields") ==
          simdjson::ondemand::json_type::string) {
        add(body);
      } else {
        ForEachElement(body, "multi_match.fields", add);
      }
    } else if (key == "type") {
      const auto type = String(body, "multi_match.type");
      if (type != "best_fields" && type != "most_fields") {
        Fail(
          absl::StrCat("[multi_match] type [", type, "] is not supported yet"));
      }
      best = type == "best_fields";
    } else if (key == "operator") {
      conjunction = IsConjunction(body);
    } else {
      Fail(absl::StrCat("[multi_match] parameter [", key,
                        "] is not supported yet"));
    }
  }
  if (!query) {
    Fail("[multi_match] requires a query");
  }
  if (fields.empty()) {
    Fail("[multi_match] without fields is not supported yet");
  }
  std::vector<std::string> options;
  size_t matches = 0;
  bool boosted = false;
  for (const auto& [name, boost] : fields) {
    const auto field = FindField(scope.fields, name);
    if (field.kind == FieldKind::Unmapped) {
      continue;
    }
    auto clause =
      EqualityClause(scope, field, TextOperand(*query, field),
                     conjunction ? "plainto_tsquery" : "ts_tokenize");
    boosted |= !boost.empty();
    matches += clause.uses_match;
    options.push_back(
      boost.empty() || !clause.uses_match || scope.negated
        ? absl::StrCat("(", clause.sql, ")")
        : absl::StrCat("(", clause.sql, ")::boost(", boost, ")"));
  }
  if (options.empty()) {
    return {std::string{kMatchNone}};
  }
  if (matches != 0 && matches != options.size()) {
    Fail(
      "[multi_match] on text and other fields together is not supported yet");
  }
  if (boosted && matches == 0) {
    Fail("[multi_match] boosts only [text] fields");
  }
  const bool keeps_best = best && matches > 1 && !scope.negated;
  return {absl::StrCat("(", absl::StrJoin(options, " OR "), ")",
                       keeps_best ? "::merge('max')" : ""),
          matches != 0};
}

struct Bound {
  std::optional<Operand> value;
  bool inclusive = false;
};

// {"range": {"field": {"gte": x, "lt": y, ...}}}. The last bound of a side
// counts, null leaves the side open, and an open range finds every value. On a
// text field it compares the terms, with bounds that are not analyzed.
Clause TranslateRange(JsonValue value, const Scope& scope) {
  std::optional<Field> field;
  Bound lower;
  Bound upper;
  for (auto entry : Object(value, "range")) {
    const auto name = Key(entry);
    if (field) {
      Fail(
        absl::StrCat("[range] query doesn't support multiple fields, found [",
                     field->name, "] and [", name, "]"),
        "parsing_exception");
    }
    field = FindField(scope.fields, name);
    for (auto param : Object(Value(entry), "range")) {
      const auto key = Key(param);
      const bool below = key == "lt" || key == "lte";
      if (!below && key != "gt" && key != "gte") {
        Fail(
          absl::StrCat("[range] parameter [", key, "] is not supported yet"));
      }
      auto& bound = below ? upper : lower;
      auto operand = Value(param);
      bound.inclusive = key.ends_with('e');
      if (Type(operand, "range") == simdjson::ondemand::json_type::null) {
        bound.value.reset();
      } else if (field->kind == FieldKind::Text) {
        bound.value = ExactOperand(TermLiteral(Text(operand, "range")));
      } else {
        bound.value = ReadOperand(operand, *field);
      }
    }
  }
  if (!field) {
    Fail("[range] requires a field");
  }
  if (!lower.value && !upper.value) {
    return field->kind == FieldKind::Unmapped
             ? Clause{std::string{kMatchNone}}
             : Clause{absl::StrCat(field->sql, " IS NOT NULL")};
  }
  if (field->kind == FieldKind::Text) {
    const auto side = [](const Bound& bound) -> std::string_view {
      return bound.value ? std::string_view{bound.value->first} : "NULL";
    };
    return FieldClause(
      scope, *field,
      absl::StrCat(field->sql, " @@ ts_between(", side(lower), ", ",
                   side(upper), ", ", lower.inclusive ? "true" : "false", ", ",
                   upper.inclusive ? "true" : "false",
                   ")::tokenize('keyword')"),
      /*uses_match=*/true);
  }
  std::vector<std::string> bounds;
  if (lower.value) {
    bounds.push_back(lower.inclusive
                       ? absl::StrCat(field->sql, " >= ", lower.value->first)
                       : absl::StrCat(field->sql, " > ", lower.value->last));
  }
  if (upper.value) {
    bounds.push_back(upper.inclusive
                       ? absl::StrCat(field->sql, " <= ", upper.value->last)
                       : absl::StrCat(field->sql, " < ", upper.value->first));
  }
  return FieldClause(scope, *field, absl::StrJoin(bounds, " AND "),
                     /*uses_match=*/false);
}

// A clause group value is a single query object or an array of them.
std::vector<Clause> TranslateGroup(JsonValue value, const Scope& scope,
                                   std::string_view what) {
  std::vector<Clause> out;
  if (Type(value, what) == simdjson::ondemand::json_type::array) {
    ForEachElement(value, what, [&](JsonValue item) {
      out.push_back(TranslateQuery(item, scope));
    });
  } else {
    out.push_back(TranslateQuery(value, scope));
  }
  return out;
}

// The planner takes an OR over the index as a whole or not at all, so each of
// its clauses has to be full-text or none.
void JoinClauses(std::span<const Clause> clauses, bool ored,
                 std::string_view what, Clause& out) {
  bool any_match = false;
  bool any_filter = false;
  for (const auto& clause : clauses) {
    any_match |= clause.uses_match;
    any_filter |=
      clause.uses_filter ||
      (!clause.uses_match && clause.sql != "TRUE" && clause.sql != kMatchNone);
  }
  if (ored && any_match && any_filter && clauses.size() > 1) {
    Fail(absl::StrCat(
      "[", what, "] mixing full-text and filter clauses is not supported yet"));
  }
  out.uses_match |= any_match;
  out.uses_filter |= any_filter;
}

std::string JoinSql(std::span<const Clause> clauses, std::string_view op) {
  return absl::StrJoin(clauses, op, [](std::string* out, const Clause& clause) {
    absl::StrAppend(out, "(", clause.sql, ")");
  });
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
      must.insert(must.end(), std::make_move_iterator(group.begin()),
                  std::make_move_iterator(group.end()));
    } else if (key == "must_not") {
      auto group = TranslateGroup(
        Value(entry),
        Scope{
          .fields = scope.fields, .negated = true, .inverted = !scope.inverted},
        key);
      for (auto& clause : group) {
        clause.sql = clause.sql == "TRUE" ? std::string{kMatchNone}
                     : clause.sql == kMatchNone
                       ? "TRUE"
                       : absl::StrCat("NOT (", clause.sql, ")");
      }
      must_not.insert(must_not.end(), std::make_move_iterator(group.begin()),
                      std::make_move_iterator(group.end()));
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

  auto parts = std::move(must);
  absl::c_move(must_not, std::back_inserter(parts));
  if (!should.empty() && min_should == 1) {
    std::erase_if(
      should, [](const Clause& clause) { return clause.sql == kMatchNone; });
    auto& any = parts.emplace_back();
    JoinClauses(should, true, "should", any);
    any.sql =
      should.empty() ? std::string{kMatchNone} : JoinSql(should, " OR ");
  }
  if (absl::c_any_of(
        parts, [](const Clause& part) { return part.sql == kMatchNone; })) {
    return {std::string{kMatchNone}};
  }
  Clause out;
  JoinClauses(parts, scope.inverted, "must_not", out);
  out.sql = parts.empty() ? "TRUE" : JoinSql(parts, " AND ");
  return out;
}

// What Elasticsearch has and this API doesn't: other names are errors there
// too.
constexpr std::string_view kOtherQueries[] = {
  "boosting",
  "combined_fields",
  "constant_score",
  "dis_max",
  "distance_feature",
  "function_score",
  "fuzzy",
  "geo_bounding_box",
  "geo_distance",
  "geo_grid",
  "geo_polygon",
  "geo_shape",
  "has_child",
  "has_parent",
  "intervals",
  "knn",
  "match_bool_prefix",
  "match_none",
  "match_phrase_prefix",
  "more_like_this",
  "nested",
  "parent_id",
  "percolate",
  "pinned",
  "query_string",
  "rank_feature",
  "regexp",
  "rule",
  "script",
  "script_score",
  "semantic",
  "shape",
  "simple_query_string",
  "span_containing",
  "span_field_masking",
  "span_first",
  "span_multi",
  "span_near",
  "span_not",
  "span_or",
  "span_term",
  "span_within",
  "sparse_vector",
  "terms_set",
  "text_expansion",
  "weighted_tokens",
  "wrapper",
};

constexpr std::string_view kOtherAggregations[] = {
  "adjacency_matrix",
  "auto_date_histogram",
  "avg_bucket",
  "boxplot",
  "bucket_correlation",
  "bucket_count_ks_test",
  "bucket_script",
  "bucket_selector",
  "bucket_sort",
  "categorize_text",
  "change_point",
  "children",
  "composite",
  "cumulative_cardinality",
  "cumulative_sum",
  "date_range",
  "derivative",
  "diversified_sampler",
  "extended_stats",
  "extended_stats_bucket",
  "frequent_item_sets",
  "geo_bounds",
  "geo_centroid",
  "geo_distance",
  "geo_line",
  "geohash_grid",
  "geohex_grid",
  "geotile_grid",
  "global",
  "histogram",
  "inference",
  "ip_prefix",
  "ip_range",
  "matrix_stats",
  "max_bucket",
  "median_absolute_deviation",
  "min_bucket",
  "moving_fn",
  "moving_percentiles",
  "multi_terms",
  "nested",
  "normalize",
  "parent",
  "percentile_ranks",
  "percentiles",
  "percentiles_bucket",
  "random_sampler",
  "range",
  "rare_terms",
  "rate",
  "reset_tracking",
  "reverse_nested",
  "sampler",
  "scripted_metric",
  "serial_diff",
  "significant_terms",
  "significant_text",
  "stats_bucket",
  "string_stats",
  "sum_bucket",
  "t_test",
  "time_series",
  "top_hits",
  "top_metrics",
  "variable_width_histogram",
  "weighted_avg",
};

constexpr std::string_view kOtherSearchKeys[] = {
  "collapse",
  "ext",
  "highlight",
  "include_named_queries_score",
  "indices_boost",
  "knn",
  "min_score",
  "pit",
  "post_filter",
  "profile",
  "rescore",
  "retriever",
  "runtime_mappings",
  "script_fields",
  "seq_no_primary_term",
  "slice",
  "stats",
  "suggest",
  "terminate_after",
  "timeout",
  "track_scores",
  "version",
};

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
    } else if (key == "terms") {
      out = TranslateTerms(Value(entry), scope);
    } else if (key == "range") {
      out = TranslateRange(Value(entry), scope);
    } else if (key == "exists") {
      out = TranslateExists(Value(entry), scope);
    } else if (key == "ids") {
      out = TranslateIds(Value(entry));
    } else if (key == "prefix" || key == "wildcard") {
      out = TranslatePattern(Value(entry), scope, key == "wildcard");
    } else if (key == "multi_match") {
      out = TranslateMultiMatch(Value(entry), scope);
    } else if (key == "bool") {
      out = TranslateBool(Value(entry), scope);
    } else if (absl::c_linear_search(kOtherQueries, key)) {
      Fail(absl::StrCat("query type [", key, "] is not supported yet"));
    } else {
      Fail(absl::StrCat("unknown query [", key, "]"), "parsing_exception");
    }
  }
  if (out.sql.empty()) {
    Fail("a query must have exactly one clause");
  }
  return out;
}

Field SortableField(const FieldTypes& fields, std::string_view name) {
  auto field = FindField(fields, name);
  if (field.kind == FieldKind::Text) {
    Fail(absl::StrCat("Fielddata is disabled on [", name,
                      "]. Text fields are not optimised for operations that "
                      "require per-document field data like aggregations and "
                      "sorting. Please use a keyword field instead."));
  }
  return field;
}

// Documents have no fixed place here, so their order is that of the rows.
Field SortedField(const FieldTypes& fields, std::string_view name) {
  if (name == "_score") {
    return {.name = name, .kind = FieldKind::Number, .type = "float"};
  }
  if (name != "_doc" && name != "_shard_doc") {
    return SortableField(fields, name);
  }
  if (fields.contains("rowid")) {
    Fail(absl::StrCat("sorting by [", name,
                      "] in an index with a field [rowid] is not supported "
                      "yet"));
  }
  return {.name = name,
          .kind = FieldKind::Number,
          .type = "long",
          .column = "rowid",
          .sql = "rowid"};
}

std::string_view MissingValue(const Field& field, bool descending) {
  if (field.kind == FieldKind::Keyword || field.kind == FieldKind::Unmapped) {
    return "null";
  }
  if (field.type == "integer") {
    return descending ? "-2147483648" : "2147483647";
  }
  if (field.type == "double" || field.type == "float") {
    return descending ? R"("-Infinity")" : R"("Infinity")";
  }
  return descending ? "-9223372036854775808" : "9223372036854775807";
}

void AddSort(std::string_view name, std::string_view order,
             const FieldTypes& fields, SearchRequest& out) {
  if (order != "asc" && order != "desc") {
    Fail(absl::StrCat("unknown sort order [", order, "]"));
  }
  const bool descending = order == "desc";
  auto field = SortedField(fields, name);
  // Dates sort by the millisecond, as Elasticsearch keeps them: two dates in
  // one millisecond leave the order to the next field.
  if (!out.sort_fields.empty()) {
    auto& previous = out.sort_fields.back();
    previous.by_millisecond =
      FindField(fields, previous.name).kind == FieldKind::Date;
  }
  out.sort_fields.push_back({
    .name = std::string{name},
    .column = field.sql,
    .shown = field.kind == FieldKind::Boolean
               ? absl::StrCat(field.sql, "::INTEGER")
               : field.sql,
    .missing = MissingValue(field, descending),
    .is_score = name == "_score",
    .descending = descending,
  });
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
      for (auto param : Object(body, "sort")) {
        const auto key = Key(param);
        if (key != "order") {
          Fail(
            absl::StrCat("[sort] parameter [", key, "] is not supported yet"));
        }
        order = String(Value(param), "sort.order");
      }
      AddSort(name, order, fields, out);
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

// The value of a cursor as SQL; nullopt = the document has no value.
std::optional<Operand> ReadCursor(JsonValue value, const Field& field,
                                  std::string_view missing, size_t position) {
  constexpr std::string_view kWhat = "search_after";
  const auto type = Type(value, kWhat);
  if (type == simdjson::ondemand::json_type::null) {
    if (field.kind != FieldKind::Keyword) {
      Fail(absl::StrCat("[search_after] value at position ", position,
                        " cannot be null for sort field [", field.name, "]"));
    }
    return std::nullopt;
  }
  const auto text = Text(value, kWhat);
  if (field.kind == FieldKind::Keyword) {
    return TextOperand(text, field);
  }
  if (text == absl::StripSuffix(absl::StripPrefix(missing, "\""), "\"")) {
    return std::nullopt;
  }
  if (field.kind == FieldKind::Date &&
      type == simdjson::ondemand::json_type::string) {
    auto date = connector::EsDateFromText(text);
    if (date) {
      date->last.value = date->first.value + 999;
    }
    return DateOperand(date, field);
  }
  if (field.kind == FieldKind::Number &&
      (field.type == "long" || field.type == "integer") &&
      text.find_first_not_of("-0123456789") != std::string::npos) {
    Fail(absl::StrCat("Failed to parse search_after value for field [",
                      field.name, "]."));
  }
  if (field.kind == FieldKind::Boolean && (text == "0" || text == "1")) {
    return TextOperand(text == "1" ? "true" : "false", field);
  }
  return type == simdjson::ondemand::json_type::string
           ? TextOperand(text, field)
           : ReadOperand(value, field);
}

std::string TranslateSearchAfter(JsonValue value,
                                 std::span<const SortField> keys,
                                 const FieldTypes& fields) {
  std::vector<std::optional<Operand>> cursor;
  size_t count = 0;
  ForEachElement(value, "search_after", [&](JsonValue item) {
    if (count < keys.size()) {
      if (keys[count].is_score) {
        Fail("[search_after] with a sort by [_score] is not supported yet");
      }
      const auto field = SortedField(fields, keys[count].name);
      if (field.kind == FieldKind::Unmapped) {
        Fail(absl::StrCat("No mapping found for [", field.name,
                          "] in order to sort on"),
             "query_shard_exception");
      }
      cursor.push_back(ReadCursor(item, field, keys[count].missing, count));
    }
    ++count;
  });
  if (keys.empty()) {
    Fail("Sort must contain at least one field.");
  }
  if (count != keys.size()) {
    Fail(absl::StrCat("search_after has ", count, " value(s) but sort has ",
                      keys.size(), "."));
  }
  std::string after;
  for (size_t i = keys.size(); i-- > 0;) {
    const auto& name = keys[i].column;
    const auto& at = cursor[i];
    const auto same =
      at ? absl::StrCat(name, " BETWEEN ", at->first, " AND ", at->last)
         : absl::StrCat(name, " IS NULL");
    const auto tied = after.empty()
                        ? std::string{}
                        : absl::StrCat("(", same, " AND ", after, ")");
    if (!at) {
      after = tied.empty() ? std::string{kMatchNone} : tied;
      continue;
    }
    after =
      absl::StrCat("(", name, keys[i].descending ? " < " : " > ",
                   keys[i].descending ? at->first : at->last, " OR ", name,
                   " IS NULL", tied.empty() ? "" : " OR ", tied, ")");
  }
  return after;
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

Aggregation::Bucket ReadAggregationFilter(std::string_view key, JsonValue value,
                                          const FieldTypes& fields) {
  auto clause = TranslateQuery(value, Scope{fields});
  return {std::string{key}, {std::move(clause.sql), clause.uses_match}};
}

void ReadAggregationFilters(JsonValue value, const FieldTypes& fields,
                            Aggregation& agg) {
  bool keyed = true;
  bool other = true;
  bool other_given = false;
  for (auto entry : Object(value, "filters")) {
    const auto key = Key(entry);
    auto param = Value(entry);
    const auto unknown = [&] {
      FailToken(param, absl::StrCat(agg.name, "]: [", key));
    };
    const auto type = Type(param, key);
    if (key == "filters" && type == simdjson::ondemand::json_type::object) {
      for (auto filter : Object(param, key)) {
        agg.filters.push_back(
          ReadAggregationFilter(Key(filter), Value(filter), fields));
      }
      absl::c_stable_sort(agg.filters, [](const auto& lhs, const auto& rhs) {
        return lhs.key < rhs.key;
      });
    } else if (key == "filters" &&
               type == simdjson::ondemand::json_type::array) {
      agg.buckets = Aggregation::Buckets::kAnonymous;
      ForEachElement(param, key, [&](JsonValue filter) {
        agg.filters.push_back(ReadAggregationFilter({}, filter, fields));
      });
    } else if (key == "other_bucket" &&
               type == simdjson::ondemand::json_type::boolean) {
      other = Bool(param, key);
      other_given = true;
    } else if (key == "other_bucket_key" &&
               type == simdjson::ondemand::json_type::string) {
      agg.other = String(param, key);
    } else if (key == "keyed" &&
               type == simdjson::ondemand::json_type::boolean) {
      keyed = Bool(param, key);
    } else {
      unknown();
    }
  }
  if (agg.filters.empty()) {
    Fail("[filters] cannot be empty.");
  }
  if (!other) {
    agg.other.reset();
  } else if (other_given && !agg.other) {
    agg.other = "_other_";
  }
  if (!keyed && agg.buckets == Aggregation::Buckets::kKeyed) {
    agg.buckets = Aggregation::Buckets::kListed;
  }
}

Aggregation TranslateAggregation(std::string_view name, JsonValue value,
                                 const FieldTypes& fields) {
  Aggregation agg;
  agg.name = name;
  bool has_kind = false;
  for (auto entry : Object(value, "aggs")) {
    const auto key = Key(entry);
    if (key == "aggs" || key == "aggregations") {
      Fail("sub-aggregations are not supported yet");
    }
    if (key == "meta") {
      Fail("[meta] of an aggregation is not supported yet");
    }
    if (has_kind) {
      Fail(absl::StrCat("aggregation [", name, "] must have exactly one type"));
    }
    has_kind = true;
    agg.type = key;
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
    } else if (key == "stats") {
      agg.kind = Aggregation::Kind::kStats;
    } else if (key == "missing") {
      agg.kind = Aggregation::Kind::kMissing;
    } else if (key == "filter") {
      agg.kind = Aggregation::Kind::kFilter;
      auto filter = Value(entry);
      if (Type(filter, key) != simdjson::ondemand::json_type::object) {
        Fail(absl::StrCat("Expected [START_OBJECT] under [filter] in [", name,
                          "]"),
             "parsing_exception");
      }
      agg.filters.push_back(ReadAggregationFilter({}, filter, fields));
      continue;
    } else if (key == "filters") {
      agg.kind = Aggregation::Kind::kFilters;
      ReadAggregationFilters(Value(entry), fields, agg);
      continue;
    } else if (absl::c_linear_search(kOtherAggregations, key)) {
      Fail(absl::StrCat("aggregation type [", key, "] is not supported yet"));
    } else {
      Fail(absl::StrCat("Unknown aggregation type [", key, "]"),
           "parsing_exception");
    }
    for (auto param : Object(Value(entry), key)) {
      const auto param_key = Key(param);
      if (param_key == "field") {
        agg.field = String(Value(param), "field");
        agg.column = [&] -> std::string {
          const bool counts_missing = agg.kind == Aggregation::Kind::kMissing;
          if (counts_missing && agg.field.starts_with('_')) {
            Fail(absl::StrCat("[missing] on the field [", agg.field,
                              "] is not supported yet"));
          }
          auto field = SortableField(fields, agg.field);
          const bool takes_unmapped =
            counts_missing || agg.kind == Aggregation::Kind::kStats;
          return takes_unmapped && field.kind == FieldKind::Unmapped
                   ? "NULL::DOUBLE"
                   : std::move(field.sql);
        }();
      } else if (param_key == "calendar_interval" &&
                 agg.kind == Aggregation::Kind::kDateHistogram) {
        agg.interval = TruncUnit(String(Value(param), "calendar_interval"));
      } else if (param_key == "size" && agg.kind == Aggregation::Kind::kTerms) {
        agg.size = Int(Value(param), "size");
        if (agg.size <= 0) {
          Fail(absl::StrCat("[size] must be greater than 0. Found [", agg.size,
                            "] in [", name, "]"));
        }
        if (agg.size > 10000) {
          Fail("[terms] with a [size] above 10000 is not supported yet");
        }
      } else {
        Fail(absl::StrCat("[", key, "] parameter [", param_key,
                          "] is not supported yet"));
      }
    }
  }
  if (!has_kind) {
    Fail(absl::StrCat("Missing definition for aggregation [", name, "]"),
         "parsing_exception");
  }
  if (!agg.filters.empty()) {
    return agg;
  }
  if (agg.field.empty()) {
    Fail(absl::StrCat("aggregation [", name, "] requires a field"));
  }
  if (FindField(fields, agg.field).kind == FieldKind::Keyword &&
      agg.kind != Aggregation::Kind::kTerms &&
      agg.kind != Aggregation::Kind::kValueCount &&
      agg.kind != Aggregation::Kind::kMissing &&
      agg.kind != Aggregation::Kind::kCardinality) {
    Fail(absl::StrCat("Field [", agg.field,
                      "] of type [keyword] is not supported for aggregation [",
                      agg.type, "]"));
  }
  if (agg.kind == Aggregation::Kind::kDateHistogram && agg.interval.empty()) {
    Fail(absl::StrCat("aggregation [", name, "] requires calendar_interval"));
  }
  return agg;
}

constexpr int64_t kNoTotal = -1;

int64_t TotalLimit(int64_t hits) {
  if (hits < kNoTotal || hits > kAllHits) {
    Fail(
      absl::StrCat("[track_total_hits] parameter must be positive or equals "
                   "to -1, got ",
                   hits));
  }
  return hits;
}

int64_t ReadTotalLimit(JsonValue value) {
  constexpr std::string_view kWhat = "track_total_hits";
  switch (Type(value, kWhat)) {
    case simdjson::ondemand::json_type::boolean:
      return Bool(value, kWhat) ? kAllHits : kNoTotal;
    case simdjson::ondemand::json_type::string: {
      const auto text = String(value, kWhat);
      if (text == "true" || text == "false") {
        return text == "true" ? kAllHits : kNoTotal;
      }
      int64_t hits = 0;
      if (!absl::SimpleAtoi(text, &hits)) {
        Fail(absl::StrCat("For input string: \"", text, "\""),
             "number_format_exception");
      }
      return TotalLimit(hits);
    }
    case simdjson::ondemand::json_type::number: {
      double hits = 0;
      if (value.get_double().get(hits) != simdjson::SUCCESS ||
          std::abs(hits) > 1e18) {
        Fail("[track_total_hits] is out of range");
      }
      return TotalLimit(static_cast<int64_t>(hits));
    }
    default:
      FailToken(value, kWhat);
  }
}

int64_t UrlInt(const HttpParam& param) {
  int64_t value = 0;
  if (!absl::SimpleAtoi(param.value, &value)) {
    Fail(absl::StrCat("Failed to parse int parameter [", param.name,
                      "] with value [", param.value, "]"));
  }
  return value;
}

struct HitFieldRequest {
  std::string name;
  std::string format;
};

HitFieldRequest ReadHitField(JsonValue value, std::string_view what) {
  HitFieldRequest out;
  if (Type(value, what) != simdjson::ondemand::json_type::object) {
    out.name = Text(value, what);
    return out;
  }
  bool named = false;
  for (auto entry : Object(value, what)) {
    const auto key = Key(entry);
    if (key == "field") {
      out.name = String(Value(entry), key);
      named = true;
    } else if (key == "format") {
      out.format = String(Value(entry), key);
    } else if (key == "include_unmapped") {
      Bool(Value(entry), key);
    } else {
      Fail(absl::StrCat("[fetch_field_and_format] unknown field [", key, "]"),
           "x_content_parse_exception");
    }
  }
  if (!named) {
    Fail("Required [field]");
  }
  return out;
}

void AddHitField(const Field& field, std::string_view format, bool doc_value,
                 const FieldTypes& fields, SearchRequest& out) {
  HitField added{
    .name = std::string{field.name},
    .sql = field.sql,
    .ignoring = doc_value || field.ignore_above.empty()
                  ? std::string{}
                  : fields.find(field.name)->second.column,
    .type = field.type,
    .doc_value = doc_value,
  };
  if (!format.empty()) {
    if (field.kind == FieldKind::Date) {
      added.epoch_millis = format == "epoch_millis";
      if (!added.epoch_millis && format != "strict_date_optional_time" &&
          format != "strict_date_time" && format != "date_time") {
        Fail(absl::StrCat("the format [", format, "] is not supported yet"));
      }
    } else if (field.kind == FieldKind::Number) {
      Fail("the format of a number is not supported yet");
    } else {
      Fail(absl::StrCat("Field [", field.name, "] of type [", field.type,
                        "] doesn't support formats."));
    }
  }
  const auto same = absl::c_find_if(out.hit_fields, [&](const HitField& other) {
    return other.name == added.name;
  });
  if (same == out.hit_fields.end()) {
    out.hit_fields.push_back(std::move(added));
  } else if (same->doc_value || !doc_value) {
    *same = std::move(added);
  }
}

void AddHitFields(const HitFieldRequest& request, bool doc_value,
                  const FieldTypes& fields, SearchRequest& out) {
  const auto& [name, format] = request;
  const auto refuse = [](std::string_view metadata) {
    Fail(absl::StrCat("the value of [", metadata, "] is not supported yet"));
  };
  if (!absl::StrContains(name, '*')) {
    if (name.starts_with('_') && (doc_value || name != "_id")) {
      refuse(name);
    }
    const auto field =
      doc_value ? SortableField(fields, name) : FindField(fields, name);
    if (field.kind != FieldKind::Unmapped) {
      AddHitField(field, format, doc_value, fields, out);
    }
    return;
  }
  if (doc_value) {
    constexpr std::string_view kMetadata[] = {
      "_doc_count", "_feature",     "_field_names",    "_id",
      "_ignored",   "_index",       "_ignored_source", "_index_mode",
      "_routing",   "_nested_path", "_seq_no",         "_source",
      "_tier",      "_version",
    };
    for (const auto metadata : kMetadata) {
      if (MatchesWildcard(metadata, name)) {
        refuse(metadata);
      }
    }
  }
  std::vector<std::string_view> names;
  for (const auto& [mapped, _] : fields) {
    if (MatchesWildcard(mapped, name)) {
      names.emplace_back(mapped);
    }
  }
  absl::c_sort(names);
  for (const auto mapped : names) {
    AddHitField(
      doc_value ? SortableField(fields, mapped) : FindField(fields, mapped),
      format, doc_value, fields, out);
  }
}

void ReadHitFields(JsonValue value, bool doc_value, std::string_view what,
                   const FieldTypes& fields, SearchRequest& out) {
  if (Type(value, what) != simdjson::ondemand::json_type::array) {
    FailToken(value, what);
  }
  ForEachElement(value, what, [&](JsonValue element) {
    AddHitFields(ReadHitField(element, what), doc_value, fields, out);
  });
}

std::vector<std::string> ReadStoredFields(JsonValue value) {
  constexpr std::string_view kWhat = "stored_fields";
  switch (Type(value, kWhat)) {
    case simdjson::ondemand::json_type::string:
      return {std::string{String(value, kWhat)}};
    case simdjson::ondemand::json_type::array: {
      std::vector<std::string> names;
      ForEachElement(value, kWhat, [&](JsonValue name) {
        names.push_back(Text(name, kWhat));
      });
      return names;
    }
    default:
      FailToken(value, kWhat);
  }
}

void ApplyStoredFields(SearchRequest& out) {
  const auto& names = *out.stored_fields;
  if (!absl::c_linear_search(names, "_none_")) {
    if (absl::c_linear_search(names, "_source")) {
      out.source.fetch = true;
    } else {
      ApplyStoredFields(names, out.source);
    }
    return;
  }
  constexpr std::string_view kInvalid = "action_request_validation_exception";
  if (names.size() > 1) {
    Fail("cannot combine _none_ with other fields");
  }
  if (out.source.given && out.source.fetch) {
    Fail(
      "Validation Failed: 1: [stored_fields] cannot be disabled if "
      "[_source] is requested;",
      kInvalid);
  }
  if (absl::c_any_of(out.hit_fields,
                     [](const HitField& field) { return !field.doc_value; })) {
    Fail(
      "Validation Failed: 1: [stored_fields] cannot be disabled when using "
      "the [fields] option;",
      kInvalid);
  }
  out.source.fetch = false;
  out.shows_id = false;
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
    } else if (param.name == "track_total_hits") {
      out.total_up_to = param.value == "true"    ? kAllHits
                        : param.value == "false" ? kNoTotal
                                                 : TotalLimit(UrlInt(param));
    } else if (param.name == "docvalue_fields") {
      for (auto& name : SplitPaths(param.value)) {
        AddHitFields({.name = std::move(name)}, true, fields, out);
      }
    } else if (param.name == "stored_fields") {
      out.stored_fields = SplitPaths(param.value);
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
  ReadSourceFilter(query, out.source);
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
void ReadBody(std::string_view body, F&& fill) {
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
  if (!json.Document().at_end()) {
    Fail("unexpected text after the request body", "parsing_exception");
  }
}

template<typename F>
bool ParseBody(std::string_view body, HttpResponseWriter& writer, F&& fill) {
  return Guarded(writer, [&] { ReadBody(body, fill); });
}

template<typename F>
bool ParseQueryBody(std::string_view body, const FieldTypes& fields,
                    SearchRequest& out, HttpResponseWriter& writer,
                    bool required, F&& read) {
  bool given = false;
  const bool ok = ParseBody(body, writer, [&](JsonObject& object) {
    for (auto entry : object) {
      const auto key = Key(entry);
      if (key != "query") {
        if (read(key, Value(entry))) {
          continue;
        }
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

std::string ReadNames(JsonValue value, std::string_view what) {
  if (Type(value, what) == simdjson::ondemand::json_type::string) {
    return String(value, what);
  }
  std::vector<std::string> names;
  ForEachElement(value, what,
                 [&](JsonValue name) { names.push_back(String(name, what)); });
  return absl::StrJoin(names, ",");
}

bool Flag(JsonValue value, std::string_view what) {
  const auto text = Text(value, what);
  if (text != "true" && text != "false") {
    Fail(absl::StrCat("Failed to parse value [", text,
                      "] as only [true] or [false] are allowed."));
  }
  return text == "true";
}

void ReadMsearchParameter(std::string_view key, JsonValue value,
                          MsearchItem& out) {
  if (key == "index") {
    out.index = ReadNames(value, key);
    return;
  }
  if (key == "ignore_unavailable") {
    out.options.ignore_unavailable = Flag(value, key);
    return;
  }
  if (key == "allow_no_indices") {
    out.options.allow_no_indices = Flag(value, key);
    return;
  }
  if (key == "expand_wildcards") {
    if (const auto error = ReadWildcards(ReadNames(value, key), out.options);
        !error.empty()) {
      Fail(error);
    }
    return;
  }
  // Parameters that change nothing here, and the value that alone keeps it so.
  constexpr std::string_view kAny;
  static constexpr std::pair<std::string_view, std::string_view> kHints[] = {
    {"preference", kAny},
    {"request_cache", kAny},
    {"allow_partial_search_results", kAny},
    {"ccs_minimize_roundtrips", kAny},
    {"search_type", "query_then_fetch"},
  };
  const auto* const hint = absl::c_find_if(
    kHints, [&](const auto& entry) { return entry.first == key; });
  if (hint == std::end(kHints)) {
    Fail(
      absl::StrCat("key [", key, "] is not supported in the metadata section"));
  }
  if (hint->second != kAny && Text(value, key) != hint->second) {
    Fail(absl::StrCat("only [", hint->second, "] is supported for [", key,
                      "] yet"));
  }
}

MgetDoc ReadMgetDoc(JsonValue value, std::string_view index) {
  MgetDoc doc{.index = std::string{index}};
  for (auto entry : Object(value, "docs")) {
    const auto key = Key(entry);
    auto param = Value(entry);
    if (key == "_index") {
      doc.index = String(param, key);
    } else if (key == "_id") {
      if (Type(param, key) != simdjson::ondemand::json_type::null) {
        doc.id = Text(param, key);
      }
    } else if (key == "_source") {
      ReadSourceFilter(param, doc.source.emplace());
    } else if (key == "stored_fields") {
      doc.stored_fields = ReadStoredFields(param);
    } else {
      Fail(absl::StrCat("[_mget] document parameter [", key,
                        "] is not supported yet"),
           "parse_exception");
    }
  }
  return doc;
}

// What of the body and the parameters is right or wrong without the index.
void ReadSearch(std::string_view body, std::span<const HttpParam> query,
                const FieldTypes& fields, bool plain_total,
                SearchRequest& out) {
  ReadBody(body, [&](JsonObject& object) {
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
          out.aggs.push_back(
            TranslateAggregation(Key(agg), Value(agg), fields));
        }
      } else if (key == "size") {
        out.size = Int(Value(entry), "size");
      } else if (key == "from") {
        out.from = Int(Value(entry), "from");
      } else if (key == "sort") {
        TranslateSort(Value(entry), fields, out);
      } else if (key == "search_after") {
        auto values = Value(entry);
        if (Type(values, key) != simdjson::ondemand::json_type::array) {
          FailToken(values, key);
        }
        std::string_view raw;
        if (values.raw_json().get(raw) != simdjson::SUCCESS) {
          Fail("malformed [search_after]");
        }
        out.cursor = raw;
        if (absl::StripAsciiWhitespace(raw.substr(1, raw.size() - 2)).empty()) {
          Fail("Values must contains at least one value.");
        }
      } else if (key == "_source") {
        ReadSourceFilter(Value(entry), out.source);
      } else if (key == "fields" || key == "docvalue_fields") {
        ReadHitFields(Value(entry), key != "fields", key, fields, out);
      } else if (key == "stored_fields") {
        out.stored_fields = ReadStoredFields(Value(entry));
      } else if (key == "track_total_hits") {
        out.total_up_to = ReadTotalLimit(Value(entry));
      } else if (key == "explain") {
        out.explain = Bool(Value(entry), key);
      } else if (absl::c_linear_search(kOtherSearchKeys, key)) {
        Fail(
          absl::StrCat("request parameter [", key, "] is not supported yet"));
      } else {
        FailToken(Value(entry), key);
      }
    }
  });
  ApplyUrl(query, fields, out);
  if (out.stored_fields) {
    ApplyStoredFields(out);
  }
  if (!FindParam(query, "scroll").empty()) {
    if (out.total_up_to && *out.total_up_to != kAllHits) {
      Fail(
        "Validation Failed: 1: disabling [track_total_hits] is not allowed "
        "in a scroll context;",
        "action_request_validation_exception");
    }
    out.total_up_to = kAllHits;
    if (out.size == 0) {
      Fail("Validation Failed: 1: [size] cannot be [0] in a scroll context;",
           "action_request_validation_exception");
    }
  } else if (plain_total) {
    if (!out.total_up_to) {
      out.total_up_to = kAllHits;
    } else if (*out.total_up_to != kAllHits && *out.total_up_to != kNoTotal) {
      Fail(
        absl::StrCat("[rest_total_hits_as_int] cannot be used if the "
                     "tracking of total hits is not accurate, got ",
                     *out.total_up_to));
    }
  }
  if (out.size < 0) {
    Fail(absl::StrCat("[size] parameter cannot be negative, found [", out.size,
                      "]"));
  }
  if (out.from < 0) {
    Fail(absl::StrCat("[from] parameter cannot be negative but was [", out.from,
                      "]"));
  }
  if (!out.cursor.empty() && out.from != 0) {
    Fail(
      "Validation Failed: 1: [from] parameter must be set to 0 when "
      "[search_after] is used;",
      "action_request_validation_exception");
  }
  if (out.sort_fields.size() == 1 && out.sort_fields.front().is_score &&
      out.sort_fields.front().descending && out.cursor.empty()) {
    out.sort_fields.clear();
  }
  for (auto& field : out.sort_fields) {
    if (field.is_score) {
      field.column = out.uses_match ? "BM25(t.tableoid)" : "1.0::FLOAT";
      field.shown = field.column;
    }
  }
  if (out.where == "TRUE") {
    out.where.clear();
  }
}

}  // namespace

bool ParseMsearchBody(std::string_view body, std::string_view index,
                      const connector::EsIndicesOptions& options,
                      std::vector<MsearchItem>& out,
                      HttpResponseWriter& writer) {
  if (body.empty()) {
    WriteError(writer, HttpStatus::BadRequest, "parse_exception",
               "request body or source parameter is required");
    return false;
  }
  if (!body.ends_with('\n')) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               "The msearch request must be terminated by a newline [\n]");
    return false;
  }
  const auto next_line = [&] {
    const auto end = body.find('\n');
    const auto line = absl::StripAsciiWhitespace(body.substr(0, end));
    body.remove_prefix(end + 1);
    return line;
  };
  while (!body.empty()) {
    const auto header = next_line();
    if (body.empty()) {
      break;
    }
    MsearchItem item{.index = std::string{index}, .options = options};
    const bool ok = ParseBody(header, writer, [&](JsonObject& object) {
      for (auto entry : object) {
        const auto key = Key(entry);
        ReadMsearchParameter(key, Value(entry), item);
      }
    });
    if (!ok) {
      return false;
    }
    item.body = next_line();
    if (item.body.empty()) {
      WriteError(writer, HttpStatus::BadRequest, "parsing_exception",
                 "a search body must be a JSON object, not an empty line");
      return false;
    }
    out.push_back(std::move(item));
  }
  if (out.empty()) {
    WriteError(writer, HttpStatus::BadRequest,
               "action_request_validation_exception",
               "Validation Failed: 1: no requests added;");
    return false;
  }
  return true;
}

bool ParseMgetBody(std::string_view body, std::string_view index,
                   std::vector<MgetDoc>& out, HttpResponseWriter& writer) {
  if (body.empty()) {
    WriteError(writer, HttpStatus::BadRequest, "parse_exception",
               "request body or source parameter is required");
    return false;
  }
  std::vector<MgetDoc> ids;
  const bool ok = ParseBody(body, writer, [&](JsonObject& object) {
    for (auto entry : object) {
      const auto key = Key(entry);
      if (key == "docs") {
        ForEachElement(Value(entry), key, [&](JsonValue doc) {
          out.push_back(ReadMgetDoc(doc, index));
        });
      } else if (key == "ids") {
        ForEachElement(Value(entry), key, [&](JsonValue id) {
          ids.push_back({.index = std::string{index}, .id = Text(id, key)});
        });
      } else {
        Fail(absl::StrCat("[_mget] parameter [", key, "] is not supported yet"),
             "parse_exception");
      }
    }
  });
  if (!ok) {
    return false;
  }
  absl::c_move(ids, std::back_inserter(out));
  std::string failures;
  size_t count = 0;
  const auto fail = [&](std::string_view what, size_t doc) {
    absl::StrAppend(&failures, " ", ++count, ": ", what, " is missing for doc ",
                    doc, ";");
  };
  for (size_t i = 0; i < out.size(); ++i) {
    if (out[i].index.empty()) {
      fail("index", i);
    }
    if (out[i].id.empty()) {
      fail("id", i);
    }
  }
  if (out.empty()) {
    failures = " 1: no documents to get;";
  }
  if (!failures.empty()) {
    WriteError(writer, HttpStatus::BadRequest,
               "action_request_validation_exception",
               absl::StrCat("Validation Failed:", failures));
    return false;
  }
  return true;
}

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
            out[name].type = type;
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
      }
    }
  } catch (const std::exception&) {
    return false;
  }
  return true;
}

bool ParseSearchBody(std::string_view body, std::span<const HttpParam> query,
                     const FieldTypes& fields, bool plain_total,
                     SearchRequest& out, HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    ReadSearch(body, query, fields, plain_total, out);
    if (!out.cursor.empty()) {
      utils::JsonParser json;
      JsonValue values;
      if (json.Parse(out.cursor) != simdjson::SUCCESS ||
          json.Document().get_value().get(values) != simdjson::SUCCESS) {
        Fail("malformed [search_after]");
      }
      out.after = TranslateSearchAfter(values, out.sort_fields, fields);
    }
    if (out.from + out.size > kMaxResultWindow) {
      Fail(
        absl::StrCat("Result window is too large, from + size must be less "
                     "than or equal to: [",
                     kMaxResultWindow, "] but was [", out.from + out.size,
                     "]. See the scroll api for a more efficient way to "
                     "request large data sets."));
    }
  });
}

std::optional<EsError> ReadSearchBody(std::string_view body,
                                      std::span<const HttpParam> query,
                                      bool plain_total, SearchRequest& out) {
  try {
    ReadSearch(body, query, {}, plain_total, out);
  } catch (const DslError& e) {
    if (!e.reason.ends_with(" yet") && e.type != "query_shard_exception") {
      return EsError{HttpStatus::BadRequest, e.type, e.reason};
    }
  } catch (const std::exception& e) {
    return EsError{HttpStatus::BadRequest, "parsing_exception", e.what()};
  }
  return std::nullopt;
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
    auto clause = TranslateQuery(query, Scope{fields});
    if (clause.sql != "TRUE") {
      out.where = std::move(clause.sql);
    }
    out.uses_match = clause.uses_match;
  });
}

bool TranslateFilters(std::string_view filters_json, const FieldTypes& fields,
                      std::vector<Filter>& out, HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    utils::JsonParser json;
    JsonValue filters;
    if (json.Parse(filters_json) != simdjson::SUCCESS ||
        json.Document().get_value().get(filters) != simdjson::SUCCESS) {
      Fail("malformed alias filter");
    }
    ForEachElement(filters, "filter", [&](JsonValue filter) {
      auto clause = TranslateQuery(filter, Scope{fields});
      out.emplace_back(std::move(clause.sql), clause.uses_match);
    });
  });
}

std::string QueryError(std::string_view query, std::string_view mappings) {
  FieldTypes fields;
  if (!ParseFieldTypes(mappings, fields)) {
    return "malformed index mapping";
  }
  try {
    utils::JsonParser json;
    JsonValue value;
    if (json.Parse(query) != simdjson::SUCCESS ||
        json.Document().get_value().get(value) != simdjson::SUCCESS) {
      return "malformed query";
    }
    TranslateQuery(value, Scope{fields});
  } catch (const DslError& e) {
    return e.reason;
  } catch (const std::exception& e) {
    return e.what();
  }
  return {};
}

bool ParseCountBody(std::string_view body, const FieldTypes& fields,
                    SearchRequest& out, HttpResponseWriter& writer) {
  return ParseQueryBody(body, fields, out, writer, false,
                        [](std::string_view, JsonValue) { return false; });
}

std::string ConflictsError(std::string_view conflicts) {
  return conflicts == "proceed" || conflicts == "abort"
           ? std::string{}
           : absl::StrCat(
               "conflicts may only be \"proceed\" or \"abort\" but "
               "was [",
               conflicts, "]");
}

bool ParseDeleteBody(std::string_view body, const FieldTypes& fields,
                     SearchRequest& out, std::optional<int64_t>& max_docs,
                     HttpResponseWriter& writer) {
  return ParseQueryBody(
    body, fields, out, writer, true,
    [&](std::string_view key, JsonValue value) {
      if (key == "max_docs") {
        max_docs = Int(value, key);
      } else if (key == "conflicts") {
        if (const auto error = ConflictsError(String(value, key));
            !error.empty()) {
          Fail(error);
        }
      } else {
        return false;
      }
      return true;
    });
}

bool ParseExplainBody(std::string_view body, const FieldTypes& fields,
                      SearchRequest& out, HttpResponseWriter& writer) {
  return ParseQueryBody(body, fields, out, writer, true,
                        [](std::string_view, JsonValue) { return false; });
}

}  // namespace sdb::network::http::es
