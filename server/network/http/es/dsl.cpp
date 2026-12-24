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
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>

#include <cmath>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/icu/text/text_normalizer.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <optional>
#include <ranges>
#include <span>
#include <string_view>

#include "connector/functions/es.h"
#include "connector/functions/es_doc.h"
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "network/http/es/dsl_error.h"
#include "network/http/es/lucene_regexp.h"
#include "server/utils/simdjson_sink.h"

namespace sdb::network::http::es {
namespace {

// ES caps from + size at index.max_result_window.
constexpr int64_t kMaxResultWindow = 10000;

using JsonValue = simdjson::ondemand::value;
using JsonObject = simdjson::ondemand::object;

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

std::string FieldSql(const FieldTypes& /*fields*/, std::string_view name) {
  return SqlIdentifier(name);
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

// What the clauses over columns add to the score of a hit; the full-text ones
// score in the index.
struct Score {
  double constant = 0;
  // Differs between hits, as SQL.
  std::string varying;
  // The rarity of the keyword terms every hit has, as SQL. Reading it takes a
  // scan, so where it cannot change the order of the hits `flat` stands for it.
  std::string rarity;
  double flat = 0;

  bool Empty() const {
    return constant == 0 && varying.empty() && rarity.empty();
  }
};

struct Clause {
  std::string sql;
  bool uses_match = false;
  bool uses_filter = false;
  // Always true and adds the scores of optional full-text clauses.
  std::string optional = {};
  Score score = {};
  // The index scores the clause.
  bool ranks = false;
  // An OR whose branches an OR around it would take for its own.
  bool open_or = false;
};

enum class Scoring : uint8_t {
  Scored,
  // A filter of a query that scores: the index has to be told not to.
  Hidden,
  // Nobody asks for the score.
  None,
};

struct Scope {
  const FieldTypes& fields;
  std::string_view index;
  Lookups* lookups = nullptr;

  Scoring scoring = Scoring::Scored;
  bool negated = false;
  double boost = 1;

  bool Scored() const { return scoring == Scoring::Scored; }

  Scope Boosted(double factor) const {
    auto out = *this;
    out.boost *= factor;

    return out;
  }
};

constexpr std::string_view kMatchNone = "FALSE";

// Elasticsearch's BM25 keeps the factor k1 + 1 that Lucene and we leave out.
constexpr double kScoreFactor = 2.2;

std::string NumberSql(double value) { return absl::StrFormat("%.9g", value); }

std::string TextRelation(std::string_view index) {
  return absl::StrCat("\"es\".", SqlIdentifier(absl::StrCat(
                                   index, connector::kEsTextIndexSuffix)));
}

void AddTerm(std::string& sum, std::string_view term) {
  absl::StrAppend(&sum, sum.empty() ? "" : " + ", term);
}

void AddScore(Score& sum, Score score) {
  sum.constant += score.constant;
  sum.flat += score.flat;
  if (!score.varying.empty()) {
    AddTerm(sum.varying, score.varying);
  }
  if (!score.rarity.empty()) {
    AddTerm(sum.rarity, score.rarity);
  }
}

std::string ScoreSql(const Score& score) {
  std::string sum;
  if (score.constant != 0) {
    sum = NumberSql(score.constant);
  }
  for (const std::string_view part : {score.varying, score.rarity}) {
    if (!part.empty()) {
      AddTerm(sum, part);
    }
  }
  return sum.empty() ? "0" : sum;
}

// Only a query that the index scores needs the clauses that must not score kept
// out of that, and it is known last: these comments mark the places. Their
// quotes make them comments that no value and no name can contain.
constexpr std::string_view kUnscored = "/*'\"unscored*/";
// The index scores a missing field, so a null check has to stay out of it.
constexpr std::string_view kNullCheck = "/*'\"null*/";

std::string RankedSql(std::string_view sql) {
  return absl::StrReplaceAll(
    sql, {{kUnscored, "::score(NULL)"}, {kNullCheck, " IS TRUE"}});
}

Clause ColumnClause(const Scope& scope, std::string sql) {
  Clause out{std::move(sql)};
  if (scope.Scored()) {
    out.score.constant = scope.boost;
  }
  return out;
}

Clause FieldClause(const Scope& scope, const Field& field, std::string sql,
                   bool uses_match) {
  if (field.kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}, false};
  }
  if (scope.negated) {
    absl::StrAppend(&sql, " AND ", FieldSql(scope.fields, field.name),
                    " IS NOT NULL");
  }
  if (!uses_match) {
    return ColumnClause(scope, std::move(sql));
  }
  return {.sql = std::move(sql), .uses_match = true, .ranks = scope.Scored()};
}

// The one place that knows how a text field is analyzed: these two and
// IndexTerm.
bool FoldsAccents(const Field& /*field*/) { return true; }

std::vector<std::string> Analyze(const Field& /*field*/,
                                 std::string_view text) {
  const auto tokenizer = irs::analysis::TextTokenizer::Make(
    {}, {.input = duckdb::LogicalTypeId::VARCHAR,
         .cache = irs::Runtime::Get().Db().GetSharedObjectCache()});
  irs::ValueAnalyzer analyzer;
  irs::ValueTokens<> tokens;
  analyzer.Analyze(*tokenizer, duckdb::string_t::Unsafe(text), tokens);
  return tokens.terms() | std::views::transform(&duckdb::string_t::GetString) |
         std::ranges::to<std::vector>();
}

// A term as the index has it, for clauses that do not analyze it.
std::string IndexTerm(const Field& field, std::string_view term) {
  if (field.kind != FieldKind::Text || !FoldsAccents(field) ||
      absl::c_all_of(term, absl::ascii_isascii)) {
    return std::string{term};
  }
  using duckdb::text::Normalizer;
  std::string folded;
  folded.resize_and_overwrite(
    Normalizer::StripMarksBound(term.size()),
    [&](char* out, size_t) { return Normalizer::StripMarks(term, out); });
  return folded;
}

std::string TermLiteral(const Field& field, std::string_view term) {
  return SqlLiteral(IndexTerm(field, term));
}

// Matches a term of the index as it is.
std::string TermQuery(std::string_view literal) {
  return absl::StrCat("ts_tokenize(", literal, ", 'keyword')");
}

enum class TextMatch : uint8_t {
  Any,
  All,
  Phrase,
};

// The engine counts a word once however often the query repeats it, so the
// repeated ones follow in queries of their own.
std::string TextQuery(const Field& field, std::string_view text,
                      TextMatch match, bool scored) {
  const std::string_view query = match == TextMatch::Phrase ? "ts_phrase("
                                 : match == TextMatch::All  ? "plainto_tsquery("
                                                            : "ts_tokenize(";
  auto sql = absl::StrCat(query, SqlLiteral(text), ")");
  if (!scored || match == TextMatch::Phrase) {
    return sql;
  }
  auto words = Analyze(field, text);
  absl::c_sort(words);
  std::vector<std::string> repeats;
  size_t seen = 0;
  for (size_t i = 1; i < words.size(); ++i) {
    seen = words[i] == words[i - 1] ? seen + 1 : 0;
    if (seen > repeats.size()) {
      repeats.emplace_back();
    }
    if (seen > 0) {
      absl::StrAppend(&repeats[seen - 1], repeats[seen - 1].empty() ? "" : " ",
                      words[i]);
    }
  }
  if (repeats.empty()) {
    return sql;
  }
  for (const auto& repeat : repeats) {
    absl::StrAppend(&sql, ", ", query, SqlLiteral(repeat), ")");
  }
  return absl::StrCat(match == TextMatch::All ? "ts_all([" : "ts_any([", sql,
                      "])");
}

std::string BoostSql(const Scope& scope) {
  return scope.Scored() || scope.negated
           ? absl::StrCat("::boost(", NumberSql(kScoreFactor * scope.boost),
                          ")")
           : "";
}

double ReadFactor(std::string_view text, std::string_view what) {
  double factor = 0;
  const auto* const end = text.data() + text.size();
  const auto [ptr, ec] = fast_float::from_chars(text.data(), end, factor);
  if (ec != std::errc{} || ptr != end || !std::isfinite(factor)) {
    Fail(absl::StrCat("malformed boost in [", what, "]"));
  }
  if (factor < 0) {
    Fail(absl::StrCat("negative [boost] are not allowed in [", what,
                      "], use a value between 0 and 1 to deboost"));
  }
  return factor;
}

double ReadBoost(JsonValue value, std::string_view what) {
  return ReadFactor(Text(value, "boost"), what);
}

Clause TextClause(const Scope& scope, const Field& field, std::string_view text,
                  TextMatch match) {
  if (match == TextMatch::Phrase && Analyze(field, text).empty()) {
    return {std::string{kMatchNone}};
  }
  return FieldClause(
    scope, field,
    absl::StrCat("(", FieldSql(scope.fields, field.name), " @@ ",
                 TextQuery(field, text, match, scope.Scored()), ")",
                 BoostSql(scope)),
    /*uses_match=*/true);
}

Clause EqualityClause(const Scope& scope, const Field& field,
                      const Operand& value) {
  const auto name = FieldSql(scope.fields, field.name);
  const auto sql =
    value.first == value.last
      ? absl::StrCat(name, " = ", value.first)
      : absl::StrCat(name, " BETWEEN ", value.first, " AND ", value.last);
  auto out = FieldClause(scope, field, sql, /*uses_match=*/false);
  const bool rarity = field.kind == FieldKind::Boolean ||
                      (field.kind == FieldKind::Keyword && field.name != "_id");
  if (rarity && scope.Scored()) {
    out.score = {
      .rarity = absl::StrCat(
        scope.boost == 1 ? "" : absl::StrCat(NumberSql(scope.boost), " * "),
        "(SELECT ln(1 + (count(", name, ") - count_if(", sql,
        ") + 0.5) / (count_if(", sql, ") + 0.5)) FROM \"es\".",
        SqlIdentifier(scope.index), ")"),
      .flat = scope.boost};
  }
  return out;
}

Clause TranslateQuery(JsonValue value, const Scope& scope);
Clause AllOf(const Scope& scope, std::vector<Clause> clauses);
Clause AnyOf(const Scope& scope, std::vector<Clause> clauses, int64_t min_match,
             bool best);

// The rows of a statement, or null in the pass that finds out it is needed.
const LookupRows* Lookup(const Scope& scope, std::string sql) {
  const auto it = scope.lookups->found.find(sql);
  if (it != scope.lookups->found.end()) {
    return &it->second;
  }
  scope.lookups->wanted.insert(std::move(sql));
  return nullptr;
}

// The type of a field whose terms a clause cannot search is an error.
void RequireTerms(const Scope& scope, const Field& field, std::string_view what,
                  std::string_view kinds) {
  if (field.kind == FieldKind::Text ||
      (field.kind == FieldKind::Keyword && field.name != "_id")) {
    return;
  }
  Fail(absl::StrCat("Can only use ", what, " queries on ", kinds,
                    " fields - not on [", field.name, "] which is of type [",
                    field.name == "_id" ? field.name
                                        : scope.fields.find(field.name)->second,
                    "]"),
       "query_shard_exception");
}

struct Fuzziness {
  int64_t distance = -1;  // negative: by the length of the word
  size_t low = 3;
  size_t high = 6;

  int64_t For(size_t length) const {
    return distance >= 0 ? distance : length < low ? 0 : length < high ? 1 : 2;
  }
};

Fuzziness ParseFuzziness(std::string_view text) {
  if (absl::EqualsIgnoreCase(text, "AUTO")) {
    return {};
  }
  Fuzziness out;
  if (absl::StartsWithIgnoreCase(text, "AUTO:")) {
    const std::vector<std::string_view> bounds =
      absl::StrSplit(text.substr(5), ',');
    if (bounds.size() != 2 || !absl::SimpleAtoi(bounds[0], &out.low) ||
        !absl::SimpleAtoi(bounds[1], &out.high)) {
      Fail("failed to find low and high distance values", "parse_exception");
    }
    if (out.low == 0 || out.low > out.high) {
      Fail(absl::StrCat("fuzziness wrongly configured [", text,
                        "]. Must be 0 < lower value <= higher value."),
           "parse_exception");
    }
    return out;
  }
  double number = 0;
  if (!absl::SimpleAtod(text, &number) || !(std::abs(number) < 1e9)) {
    Fail(absl::StrCat("fuzziness cannot be [", text, "]."));
  }
  out.distance = static_cast<int64_t>(number);
  if (out.distance < 0 || out.distance > 2) {
    Fail(absl::StrCat("Valid edit distances are [0, 1, 2] but was [",
                      out.distance, "]"));
  }
  return out;
}

struct FuzzyOptions {
  Fuzziness fuzziness;
  int64_t prefix = 0;
  int64_t expansions = 50;
  bool transpositions = true;

  // A parameter that sits beside the fuzziness of a clause.
  bool Read(std::string_view key, JsonValue value) {
    // Elasticsearch takes as many as a query may have clauses.
    static constexpr int64_t kMaxExpansions = 1024;
    if (key == "prefix_length") {
      prefix = Int(value, key);
      if (prefix < 0) {
        Fail("prefixLength cannot be negative.");
      }
    } else if (key == "max_expansions") {
      expansions = Int(value, key);
      if (expansions <= 0) {
        Fail("maxExpansions must be positive.");
      }
      if (expansions > kMaxExpansions) {
        Fail(absl::StrCat("[max_expansions] is limited to ", kMaxExpansions));
      }
    } else {
      return false;
    }
    return true;
  }
};

Clause TermClause(const Scope& scope, const Field& field,
                  std::string_view query) {
  return FieldClause(
    scope, field,
    absl::StrCat("(", FieldSql(scope.fields, field.name), " @@ ts_any([", query,
                 "]))", BoostSql(scope)),
    /*uses_match=*/true);
}

// Elasticsearch searches the closest terms of the index and scores each like
// the most frequent of them, times its similarity.
Clause FuzzyClause(const Scope& scope, const Field& field,
                   std::string_view word, const FuzzyOptions& options) {
  if (field.kind != FieldKind::Text) {
    Fail(absl::StrCat("fuzziness is supported only on [text] fields, not on [",
                      field.name, "]"));
  }
  if (word.empty()) {
    return {std::string{kMatchNone}};
  }
  const auto points = ToCodePoints(word);
  const auto distance = options.fuzziness.For(points.size());
  if (distance == 0) {
    return TermClause(scope, field, TermQuery(SqlLiteral(word)));
  }
  std::string prefix;
  std::string rest;
  for (size_t i = 0; i < points.size(); ++i) {
    AppendCodePoint(i < static_cast<size_t>(options.prefix) ? prefix : rest,
                    points[i]);
  }
  const auto name = FieldSql(scope.fields, field.name);
  const auto index = absl::StrCat(
    "\"es\".",
    SqlIdentifier(absl::StrCat(scope.index, connector::kEsTextIndexSuffix)));
  const auto* const terms = Lookup(
    scope,
    absl::StrCat(
      "SELECT term, score, docs FROM (SELECT unnest(ts_dict_agg(", name,
      ")) AS term, unnest(ts_dict_score(", name,
      ")) AS score, unnest(ts_dict_count(", name, ")) AS docs FROM ", index,
      ") WHERE term @@ ts_levenshtein(", SqlLiteral(rest), ", ", distance, ", ",
      options.transpositions ? "true" : "false", ", ", SqlLiteral(prefix),
      ") ORDER BY score DESC, term LIMIT ", options.expansions));
  if (terms == nullptr || terms->empty()) {
    return {std::string{kMatchNone}};
  }
  const auto docs = [](const auto& row) {
    double out = 0;
    std::ignore = absl::SimpleAtod(row[2], &out);
    return out;
  };
  const auto& frequent = *absl::c_max_element(
    *terms, [&](const auto& l, const auto& r) { return docs(l) < docs(r); });
  std::vector<double> boosts;
  for (const auto& row : *terms) {
    double similarity = 0;
    std::ignore = absl::SimpleAtod(row[1], &similarity);
    boosts.push_back(std::max(similarity, 0.0));
  }
  if (scope.Scored() && absl::c_any_of(*terms, [&](const auto& row) {
        return docs(row) != docs(frequent);
      })) {
    // The rarity of the most frequent term gives the number of documents with
    // the field, and so the rarity that the engine will use for each term.
    const auto* const rows = Lookup(
      scope,
      absl::StrCat("SELECT idf(t.tableoid) FROM ", index, " AS t WHERE ", name,
                   " @@ ", TermQuery(SqlLiteral(frequent[0])), " LIMIT 1"));
    double rarity = 0;
    if (rows != nullptr && !rows->empty()) {
      std::ignore = absl::SimpleAtod(rows->front()[0], &rarity);
    }
    const double all = std::exp(rarity) * (docs(frequent) + 0.5);
    for (size_t i = 0; i < boosts.size() && rarity > 0; ++i) {
      boosts[i] *= rarity / std::log(all / (docs((*terms)[i]) + 0.5));
    }
  }
  size_t next = 0;
  return TermClause(
    scope, field,
    absl::StrJoin(*terms, ", ", [&](std::string* out, const auto& row) {
      absl::StrAppend(out, TermQuery(SqlLiteral(row[0])));
      if (scope.Scored()) {
        absl::StrAppend(out, " ^ ", NumberSql(boosts[next++]));
      }
    }));
}

Clause FuzzyTextClause(const Scope& scope, const Field& field,
                       std::string_view text, const FuzzyOptions& options,
                       bool conjunction) {
  RequireTerms(scope, field, "fuzzy", "keyword and text");
  if (field.kind != FieldKind::Text) {
    return FuzzyClause(scope, field, text, options);
  }
  std::vector<Clause> words;
  for (const auto& word : Analyze(field, text)) {
    words.push_back(FuzzyClause(scope, field, word, options));
  }
  return conjunction && !words.empty()
           ? AllOf(scope, std::move(words))
           : AnyOf(scope, std::move(words), 1, /*best=*/false);
}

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

// What a clause looks for: a text field takes the text, the others a value.
struct Needle {
  Operand operand;
  std::string text;
};

Needle ReadNeedle(JsonValue value, const Field& field) {
  if (field.kind == FieldKind::Text) {
    return {.text = Text(value, field.name)};
  }
  return {.operand = ReadOperand(value, field)};
}

// {"match": {"field": "text"}} or {"field": {"query": "...", "operator":
// "and"|"or"}}. operator=or tokenizes with ANY semantics (ts_tokenize),
// operator=and requires every token (plainto_tsquery); match_phrase is the
// positional ts_phrase.
Clause TranslateMatch(JsonValue value, const Scope& scope, bool phrase) {
  const std::string_view what = phrase ? "match_phrase" : "match";
  std::optional<Needle> query;
  bool conjunction = false;
  double boost = 1;
  std::optional<Fuzziness> fuzziness;
  FuzzyOptions fuzzy;
  const auto field = ReadFieldClause(
    value, what, "query", scope,
    [&](const Field& field, std::string_view key, JsonValue param) {
      if (key == "query") {
        query = ReadNeedle(param, field);
      } else if (key == "fuzziness" && !phrase) {
        fuzziness = ParseFuzziness(Text(param, key));
      } else if (key == "fuzzy_transpositions" && !phrase) {
        fuzzy.transpositions = Bool(param, key);
      } else if (!phrase && fuzzy.Read(key, param)) {
      } else if (key == "operator" && !phrase) {
        conjunction = IsConjunction(param);
      } else if (key == "boost") {
        boost = ReadBoost(param, what);
      } else {
        return false;
      }
      return true;
    });
  if (!query) {
    Fail(absl::StrCat("[", what, "] requires a query"));
  }
  if (fuzziness && field.kind != FieldKind::Unmapped) {
    fuzzy.fuzziness = *fuzziness;
    return FuzzyTextClause(scope.Boosted(boost), field, query->text, fuzzy,
                           conjunction);
  }

  return field.kind == FieldKind::Text
           ? TextClause(scope.Boosted(boost), field, query->text,
                        phrase        ? TextMatch::Phrase
                        : conjunction ? TextMatch::All
                                      : TextMatch::Any)
           : EqualityClause(scope.Boosted(boost), field, query->operand);
}

Clause TranslateFuzzy(JsonValue value, const Scope& scope) {
  std::optional<std::string> word;
  double boost = 1;
  FuzzyOptions options;
  const auto field =
    ReadFieldClause(value, "fuzzy", "value", scope,
                    [&](const Field&, std::string_view key, JsonValue param) {
                      if (key == "value") {
                        word = Text(param, "fuzzy");
                      } else if (key == "fuzziness") {
                        options.fuzziness = ParseFuzziness(Text(param, key));
                      } else if (key == "transpositions") {
                        options.transpositions = Bool(param, key);
                      } else if (key == "boost") {
                        boost = ReadBoost(param, "fuzzy");
                      } else {
                        return options.Read(key, param);
                      }
                      return true;
                    });
  if (!word) {
    Fail("[fuzzy] requires a value");
  }
  if (field.kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}};
  }
  RequireTerms(scope, field, "fuzzy", "keyword and text");
  return FuzzyClause(scope.Boosted(boost), field, IndexTerm(field, *word),
                     options);
}

Clause TranslateTerm(JsonValue value, const Scope& scope) {
  std::optional<Needle> term;
  double boost = 1;

  const auto field = ReadFieldClause(
    value, "term", "value", scope,
    [&](const Field& field, std::string_view key, JsonValue param) {
      if (key == "value") {
        term = ReadNeedle(param, field);
      } else if (key == "boost") {
        boost = ReadBoost(param, "term");
      } else {
        return false;
      }
      return true;
    });
  if (!term) {
    Fail("[term] requires a value");
  }
  const auto within = scope.Boosted(boost);
  if (field.kind != FieldKind::Text) {
    return EqualityClause(within, field, term->operand);
  }
  return FieldClause(
    within, field,
    absl::StrCat("(", FieldSql(scope.fields, field.name),
                 " @@ ts_any(ts_tokenize([", TermLiteral(field, term->text),
                 "], 'keyword')))", BoostSql(within)),
    /*uses_match=*/true);
}

constexpr size_t kMaxTerms = 65536;

std::string AnyValue(std::string_view name, std::span<const Operand> values) {
  std::vector<std::string_view> exact;
  std::vector<std::string> options;
  for (const auto& value : values) {
    if (value.first == value.last) {
      exact.push_back(value.first);
    } else {
      options.push_back(
        absl::StrCat(name, " BETWEEN ", value.first, " AND ", value.last));
    }
  }
  if (!exact.empty()) {
    options.push_back(
      absl::StrCat(name, " IN (", absl::StrJoin(exact, ", "), ")"));
  }
  return absl::StrCat("(", absl::StrJoin(options, " OR "), ")");
}

Clause TranslateTerms(JsonValue value, const Scope& scope) {
  std::optional<Field> field;
  std::vector<Operand> terms;
  double boost = 1;
  for (auto entry : Object(value, "terms")) {
    const auto key = Key(entry);
    auto body = Value(entry);
    const auto type = Type(body, "terms");
    if (key == "boost" && type != simdjson::ondemand::json_type::array) {
      boost = ReadBoost(body, "terms");
      continue;
    }

    if (type == simdjson::ondemand::json_type::object) {
      Fail("[terms] lookup in another document is not supported yet");
    }
    if (type != simdjson::ondemand::json_type::array) {
      Fail(absl::StrCat("[terms] parameter [", key, "] is not supported yet"),
           "parsing_exception");
    }
    if (field) {
      Fail("[terms] query does not support multiple fields",
           "parsing_exception");
    }
    field = FindField(scope.fields, key);
    ForEachElement(body, "terms", [&](JsonValue term) {
      terms.push_back(field->kind == FieldKind::Text
                        ? ExactOperand(TermLiteral(*field, Text(term, "terms")))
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
  const auto within = scope.Boosted(boost);
  const auto name = FieldSql(scope.fields, field->name);

  if (field->kind != FieldKind::Text) {
    return FieldClause(within, *field, AnyValue(name, terms),
                       /*uses_match=*/false);
  }
  const auto list =
    absl::StrJoin(terms, ", ", [](std::string* out, const Operand& term) {
      absl::StrAppend(out, term.first);
    });
  return FieldClause(
    within, *field,
    absl::StrCat("(", name, " @@ ts_any(ts_tokenize([", list, "], 'keyword')))",
                 !scope.Scored() || terms.size() == 1 ? "" : "::merge('max')",
                 scope.Scored() ? absl::StrCat("::score('constant(",
                                               NumberSql(within.boost), ")')")
                                : ""),
    /*uses_match=*/true);
}

Clause TranslateExists(JsonValue value, const Scope& scope) {
  std::string name;
  double boost = 1;
  for (auto param : Object(value, "exists")) {
    const auto key = Key(param);
    if (key == "boost") {
      boost = ReadBoost(Value(param), "exists");
      continue;
    }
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
    return ColumnClause(scope.Boosted(boost), "TRUE");
  }
  if (name.front() == '_' || absl::StrContains(name, '*')) {
    Fail(absl::StrCat("[exists] on [", name, "] is not supported yet"));
  }
  const auto kind = FindField(scope.fields, name).kind;
  if (kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}};
  }
  const bool scores = kind == FieldKind::Text && scope.negated;
  return ColumnClause(scope.Boosted(boost),
                      absl::StrCat("(", FieldSql(scope.fields, name),
                                   " IS NOT NULL)", scores ? kNullCheck : ""));
}

Clause TranslateIds(JsonValue value, const Scope& scope) {
  std::vector<std::string> ids;
  double boost = 1;
  const auto add = [&](JsonValue id) {
    const auto text = Text(id, "ids.values");
    if (text.empty()) {
      Fail("Ids can't be empty");
    }
    ids.push_back(SqlLiteral(text));
  };
  for (auto param : Object(value, "ids")) {
    const auto key = Key(param);
    if (key == "boost") {
      boost = ReadBoost(Value(param), "ids");
      continue;
    }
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
  return ColumnClause(
    scope.Boosted(boost),
    absl::StrCat("\"_id\" IN (", absl::StrJoin(ids, ", "), ")"));
}

struct PatternSyntax {
  std::string_view any_run;
  std::string_view any_one;
  std::string (*literal)(char c);
  // Around an escaped character: Elasticsearch keeps its case on text fields.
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
constexpr PatternSyntax kTextRegexp{".*", ".", EscapeRegexp, "(?-i:", ")"};
constexpr PatternSyntax kKeywordRegexp{".*", ".", EscapeRegexp, "", ""};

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

// A pattern scores its boost, however many terms of a document it matches.
Clause PatternClause(const Scope& scope, const Field& field,
                     std::string_view query) {
  const auto sql =
    absl::StrCat(FieldSql(scope.fields, field.name), " @@ ", query);
  return FieldClause(
    scope, field,
    scope.Scored() && scope.boost != 1
      ? absl::StrCat("(", sql, ")::boost(", NumberSql(scope.boost), ")")
      : sql,
    /*uses_match=*/true);
}

Clause RegexpClause(const Scope& scope, const Field& field,
                    std::string_view literal) {
  if (field.kind == FieldKind::Text) {
    return PatternClause(scope, field,
                         absl::StrCat("ts_regexp(", literal, ")"));
  }
  return FieldClause(
    scope, field,
    absl::StrCat("regexp_full_match(", FieldSql(scope.fields, field.name), ", ",
                 literal, ")"),
    /*uses_match=*/false);
}

Clause TranslateRegexp(JsonValue value, const Scope& scope) {
  std::optional<std::string> pattern;
  uint8_t flags = kRegexpAll;
  bool any_case = false;
  double boost = 1;
  const auto field =
    ReadFieldClause(value, "regexp", "value", scope,
                    [&](const Field&, std::string_view key, JsonValue param) {
                      if (key == "value") {
                        pattern = Text(param, "regexp");
                      } else if (key == "flags") {
                        flags = ParseRegexpFlags(String(param, "flags"));
                      } else if (key == "case_insensitive") {
                        any_case = Bool(param, key);
                      } else if (key == "boost") {
                        boost = ReadBoost(param, "regexp");
                      } else {
                        return false;
                      }
                      return true;
                    });
  if (!pattern) {
    Fail("[regexp] requires a value");
  }
  if (field.kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}};
  }
  RequireTerms(scope, field, "regexp", "keyword and text");
  return RegexpClause(scope.Boosted(boost), field,
                      SqlLiteral(RegexpToRe2(*pattern, flags, any_case,
                                             [&](std::string_view text) {
                                               return IndexTerm(field, text);
                                             })));
}

Clause TranslatePattern(JsonValue value, const Scope& scope, bool wildcard) {
  const std::string_view what = wildcard ? "wildcard" : "prefix";
  std::optional<std::string> pattern;
  bool any_case = false;
  double boost = 1;
  const auto field =
    ReadFieldClause(value, what, "value", scope,
                    [&](const Field&, std::string_view key, JsonValue param) {
                      if (key == "value" || (wildcard && key == "wildcard")) {
                        pattern = Text(param, what);
                      } else if (key == "case_insensitive") {
                        any_case = Bool(param, key);
                      } else if (key == "boost") {
                        boost = ReadBoost(param, what);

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
  RequireTerms(scope, field, what, "keyword, text and wildcard");
  const auto name = FieldSql(scope.fields, field.name);
  const auto literal = TermLiteral(
    field, any_case
             ? absl::StrCat("(?is)",
                            ConvertPattern(*pattern, wildcard,
                                           text ? kTextRegexp : kKeywordRegexp))
           : wildcard ? ConvertPattern(*pattern, wildcard, kLike)
                      : *pattern);
  const auto within = scope.Boosted(boost);
  if (any_case) {
    return RegexpClause(within, field, literal);
  }
  if (text) {
    return PatternClause(
      within, field,
      absl::StrCat(wildcard ? "ts_like(" : "ts_starts_with(", literal, ")"));
  }
  return FieldClause(within, field,
                     wildcard
                       ? absl::StrCat(name, " LIKE ", literal)
                       : absl::StrCat("starts_with(", name, ", ", literal, ")"),
                     /*uses_match=*/false);
}

// The planner takes an OR over the index as a whole or not at all, so its
// branches have to be full-text throughout.
bool IsText(const Clause& clause) {
  return clause.uses_match && !clause.uses_filter;
}

std::string SqlWithScores(const Clause& clause) {
  return clause.optional.empty()
           ? clause.sql
           : absl::StrCat("(", clause.sql, ") AND ", clause.optional);
}

std::string JoinSql(std::span<const Clause> clauses, std::string_view op) {
  return absl::StrJoin(clauses, op, [](std::string* out, const Clause& clause) {
    absl::StrAppend(out, "(", clause.sql, ")");
  });
}

// An OR of full-text clauses that the index answers and scores.
std::string JoinText(const Scope& scope, std::span<const Clause> clauses,
                     int64_t min_match, bool best) {
  const bool max = best && scope.Scored();
  std::vector<std::string> parts;
  for (const auto& clause : clauses) {
    parts.push_back(absl::StrCat(
      "(", SqlWithScores(clause), ")",
      (max || min_match > 1) && clause.open_or ? "::merge('default')" : ""));
  }
  // The planner drops a branch that repeats another one, and its score.
  auto sorted = parts;
  absl::c_sort(sorted);
  const bool repeats =
    scope.Scored() && absl::c_adjacent_find(sorted) != sorted.end();
  return absl::StrCat("(", absl::StrJoin(parts, " OR "), ")",
                      max ? "::merge('max')"
                      : min_match > 1 || repeats
                        ? absl::StrCat("::min_match(", min_match, ")")
                        : "");
}

std::string InText(const Scope& scope, std::string_view sql) {
  return absl::StrCat("\"_id\" IN (SELECT \"_id\" FROM ",
                      TextRelation(scope.index), " WHERE ", sql, ")");
}

std::string ColumnSql(const Scope& scope, const Clause& clause) {
  return clause.uses_match ? InText(scope, clause.sql) : clause.sql;
}

// The score of the clause on its own, 0 for a document it does not match.
std::string OwnScore(const Scope& scope, const Clause& clause) {
  const auto score = ScoreSql(clause.score);
  if (!clause.ranks) {
    return clause.sql == "TRUE"
             ? score
             : absl::StrCat("CASE WHEN ", ColumnSql(scope, clause), " THEN ",
                            score, " ELSE 0 END");
  }
  return absl::StrCat(
    "coalesce((SELECT \"s\" FROM (SELECT \"_id\" AS \"i\", "
    "BM25(t.tableoid) + ",
    score, " AS \"s\" FROM ", TextRelation(scope.index), " AS t WHERE ",
    RankedSql(SqlWithScores(clause)), ") WHERE \"i\" = \"_id\"), 0)");
}

// Adds what the clauses score where they match, without requiring any of them.
void AddOptional(const Scope& scope, std::span<const Clause> clauses,
                 Clause& out) {
  std::vector<Clause> texts;
  for (const auto& clause : clauses) {
    if (clause.ranks && IsText(clause) && clause.score.Empty()) {
      texts.push_back(clause);
    } else if (clause.ranks || !clause.score.Empty()) {
      AddTerm(out.score.varying, OwnScore(scope, clause));
    }
  }
  if (!texts.empty()) {
    out.optional =
      absl::StrCat("(", JoinText(scope, texts, 1, false), " OR TRUE)");
    out.uses_match = true;
    out.ranks = true;
  }
}

void HideScore(Clause& clause) {
  if (IsText(clause)) {
    clause.sql = absl::StrCat("(", clause.sql, ")", kUnscored);
  }
}

Clause AllOf(const Scope& scope, std::vector<Clause> clauses) {
  if (clauses.size() == 1) {
    return std::move(clauses.front());
  }
  Clause out;
  std::vector<std::string_view> optional;
  for (auto& clause : clauses) {
    if (clause.sql == kMatchNone) {
      return {std::string{kMatchNone}};
    }
    out.uses_match |= clause.uses_match;
    out.uses_filter |=
      clause.uses_filter || (!clause.uses_match && clause.sql != "TRUE");
    out.ranks |= clause.ranks;
    AddScore(out.score, clause.score);
    if (!clause.optional.empty()) {
      optional.push_back(clause.optional);
    }
  }
  if (scope.scoring == Scoring::Hidden && out.uses_match && out.uses_filter) {
    absl::c_for_each(clauses, HideScore);
  }
  out.optional = absl::StrJoin(optional, " AND ");
  std::erase_if(clauses,
                [](const Clause& clause) { return clause.sql == "TRUE"; });
  out.sql = clauses.empty() ? "TRUE" : JoinSql(clauses, " AND ");
  return out;
}

// At least min_match of the clauses. best = the score is that of the best one,
// otherwise the sum.
Clause AnyOf(const Scope& scope, std::vector<Clause> clauses, int64_t min_match,
             bool best) {
  std::erase_if(clauses,
                [](const Clause& clause) { return clause.sql == kMatchNone; });
  const auto count = static_cast<int64_t>(clauses.size());
  if (min_match > count) {
    return {std::string{kMatchNone}};
  }
  if (min_match == count && (!best || count == 1)) {
    return AllOf(scope, std::move(clauses));
  }
  Clause out;
  if (absl::c_all_of(clauses, IsText) &&
      absl::c_all_of(clauses,
                     [](const Clause& c) { return c.score.Empty(); })) {
    out.sql = JoinText(scope, clauses, min_match, best);
    // The index has no NOT of such a group.
    if (scope.negated && min_match > 1) {
      return {InText(scope, out.sql)};
    }
    out.uses_match = true;
    out.ranks = scope.Scored();
    out.open_or = min_match == 1;
    return out;
  }
  out.uses_filter = true;
  if (min_match == 1 && absl::c_any_of(clauses, [](const Clause& clause) {
        return clause.sql == "TRUE";
      })) {
    out.sql = "TRUE";
    out.uses_filter = false;
  } else if (min_match == 1) {
    std::vector<Clause> texts;
    std::vector<Clause> columns;
    for (const auto& clause : clauses) {
      (IsText(clause) ? texts : columns).push_back(clause);
    }
    std::vector<std::string> options;
    if (!texts.empty()) {
      options.push_back(InText(scope, JoinSql(texts, " OR ")));
    }
    for (const auto& clause : columns) {
      options.push_back(absl::StrCat("(", ColumnSql(scope, clause), ")"));
    }
    out.sql = absl::StrCat("(", absl::StrJoin(options, " OR "), ")");
  } else {
    for (const auto& clause : clauses) {
      AddTerm(out.sql, absl::StrCat("coalesce((", ColumnSql(scope, clause),
                                    ")::INT, 0)"));
    }
    out.sql = absl::StrCat("(", out.sql, ") >= ", min_match);
  }
  if (!scope.Scored()) {
    return out;
  }
  if (!best) {
    AddOptional(scope, clauses, out);
    return out;
  }
  out.score.varying =
    absl::StrCat("greatest(",
                 absl::StrJoin(clauses, ", ",
                               [&](std::string* sql, const Clause& clause) {
                                 absl::StrAppend(sql, OwnScore(scope, clause));
                               }),
                 ")");
  return out;
}

struct MatchField {
  std::string name;
  double boost = 1;
};

MatchField ReadMatchField(std::string_view text) {
  const auto caret = text.rfind('^');
  if (caret == std::string_view::npos) {
    return {std::string{text}};
  }
  return {std::string{text.substr(0, caret)},
          ReadFactor(text.substr(caret + 1), text)};
}

Clause TranslateMultiMatch(JsonValue value, const Scope& scope) {
  std::optional<std::string> query;
  std::vector<MatchField> fields;
  bool best = true;
  bool conjunction = false;
  double boost = 1;
  std::optional<Fuzziness> fuzziness;
  FuzzyOptions fuzzy;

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
    } else if (key == "boost") {
      boost = ReadBoost(body, "multi_match");
    } else if (key == "fuzziness") {
      fuzziness = ParseFuzziness(Text(body, key));
    } else if (key == "fuzzy_transpositions") {
      fuzzy.transpositions = Bool(body, key);
    } else if (fuzzy.Read(key, body)) {
    } else {
      Fail(absl::StrCat("[multi_match] parameter [", key,
                        "] is not supported yet"));
    }
  }
  if (!query) {
    Fail("[multi_match] requires a query");
  }
  if (fields.empty()) {
    Fail("[multi_match] requires fields");
  }
  fuzzy.fuzziness = fuzziness.value_or(Fuzziness{});

  std::vector<Clause> options;
  for (const auto& [name, factor] : fields) {
    const auto field = FindField(scope.fields, name);
    if (field.kind == FieldKind::Unmapped) {
      continue;
    }
    const auto within = scope.Boosted(boost * factor);

    options.push_back(
      fuzziness ? FuzzyTextClause(within, field, *query, fuzzy, conjunction)
      : field.kind == FieldKind::Text
        ? TextClause(within, field, *query,
                     conjunction ? TextMatch::All : TextMatch::Any)
        : EqualityClause(within, field, TextOperand(*query, field)));
  }
  return AnyOf(scope, std::move(options), 1, best);
}

// {"range": {"field": {"gte": x, "lt": y, ...}}}
Clause TranslateRange(JsonValue value, const Scope& scope) {
  Field field;
  std::vector<std::string> bounds;
  double boost = 1;

  for (auto entry : Object(value, "range")) {
    if (!bounds.empty()) {
      Fail("[range] supports exactly one field");
    }
    field = FindField(scope.fields, Key(entry));
    const auto name = FieldSql(scope.fields, field.name);
    for (auto param : Object(Value(entry), "range")) {
      const auto key = Key(param);
      if (key == "boost") {
        boost = ReadBoost(Value(param), "range");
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
  return FieldClause(scope.Boosted(boost), field,
                     absl::StrJoin(bounds, " AND "),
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

// "2", "-1", "75%", "-25%" or conditions "3<90% 9<-3": above that many clauses
// the rule after the sign holds, up to the first one all of them are required.
int64_t MinShouldMatch(std::string_view text, int64_t count) {
  const auto number = [&](std::string_view digits) {
    int32_t value = 0;
    absl::ConsumePrefix(&digits, "+");
    const auto* const end = digits.data() + digits.size();
    const auto [ptr, ec] = fast_float::from_chars(digits.data(), end, value);
    if (ec != std::errc{} || ptr != end) {
      Fail(absl::StrCat("failed to create query: For input string: \"", digits,
                        "\""),
           "query_shard_exception");
    }
    return int64_t{value};
  };
  if (absl::StrContains(text, '<')) {
    int64_t result = count;
    const auto conditions =
      absl::StrReplaceAll(text, {{" <", "<"}, {"< ", "<"}});
    for (const std::string_view condition :
         absl::StrSplit(conditions, ' ', absl::SkipWhitespace())) {
      const std::pair<std::string_view, std::string_view> parts =
        absl::StrSplit(condition, absl::MaxSplits('<', 1));
      if (count <= number(parts.first)) {
        return result;
      }
      result = MinShouldMatch(parts.second, count);
    }
    return result;
  }
  const bool percent = absl::ConsumeSuffix(&text, "%");
  const auto value = number(text);
  const auto result =
    percent ? static_cast<int64_t>(static_cast<float>(count * value) / 100)
            : value;
  return std::max<int64_t>(value < 0 ? count + result : result, 0);
}

// The boost of the object, which the clauses inside it need before they are
// read.
double ScanBoost(JsonObject& object, std::string_view what) {
  JsonValue value;
  const double boost =
    object.find_field_unordered("boost").get(value) == simdjson::SUCCESS
      ? ReadBoost(value, what)
      : 1;
  if (object.reset().error() != simdjson::SUCCESS) {
    Fail(absl::StrCat("malformed [", what, "]"));
  }
  return boost;
}

// The documents of the filter, all with the boost as their score.
Clause TranslateConstantScore(JsonValue value, const Scope& scope) {
  std::optional<Clause> filter;
  double boost = 1;
  for (auto param : Object(value, "constant_score")) {
    const auto key = Key(param);
    if (key == "filter") {
      auto within = scope;
      if (scope.Scored()) {
        within.scoring = Scoring::Hidden;
      }
      filter = TranslateQuery(Value(param), within);
    } else if (key == "boost") {
      boost = ReadBoost(Value(param), "constant_score");
    } else {
      Fail(absl::StrCat("[constant_score] query does not support [", key, "]"),
           "parsing_exception");
    }
  }
  if (!filter) {
    Fail("[constant_score] requires a 'filter' element", "parsing_exception");
  }
  if (scope.Scored() && filter->sql != kMatchNone) {
    HideScore(*filter);
    filter->score.constant = scope.boost * boost;
  }
  return std::move(*filter);
}

Clause TranslateBool(JsonValue value, const Scope& outer) {
  std::vector<Clause> required;
  std::vector<Clause> should;
  std::optional<std::string> min_match;
  bool requires_match = false;
  auto groups = Object(value, "bool");
  const auto scope = outer.Boosted(ScanBoost(groups, "bool"));
  for (auto entry : groups) {
    const auto key = Key(entry);
    if (key == "boost") {
      Value(entry);
    } else if (key == "must" || key == "filter") {
      auto within = scope;
      const bool hides = key == "filter" && scope.Scored();
      if (hides) {
        within.scoring = Scoring::Hidden;
      }
      auto group = TranslateGroup(Value(entry), within, key);
      requires_match |= !group.empty();
      if (hides) {
        absl::c_for_each(group, HideScore);
      }
      absl::c_move(group, std::back_inserter(required));
    } else if (key == "must_not") {
      auto within = scope;
      within.scoring = Scoring::None;
      within.negated = true;
      for (auto& clause : TranslateGroup(Value(entry), within, key)) {
        Clause negation{.uses_match = IsText(clause)};
        if (clause.sql == "TRUE" || clause.sql == kMatchNone) {
          negation.sql = clause.sql == "TRUE" ? kMatchNone : "TRUE";
        } else {
          negation.sql = absl::StrCat(
            "NOT (",
            negation.uses_match ? clause.sql : ColumnSql(scope, clause), ")");
        }
        if (scope.scoring != Scoring::None) {
          HideScore(negation);
        }
        required.push_back(std::move(negation));
      }
    } else if (key == "should") {
      absl::c_move(TranslateGroup(Value(entry), scope, key),
                   std::back_inserter(should));
    } else if (key == "minimum_should_match") {
      auto param = Value(entry);
      if (Type(param, key) != simdjson::ondemand::json_type::null) {
        min_match = Text(param, key);
      }
    } else {
      Fail(absl::StrCat("[bool] parameter [", key, "] is not supported yet"));
    }
  }
  if (required.empty() && should.empty()) {
    return ColumnClause(scope, "TRUE");
  }
  auto min_should =
    min_match ? MinShouldMatch(*min_match, static_cast<int64_t>(should.size()))
              : 0;
  if (!requires_match && !should.empty()) {
    min_should = std::max<int64_t>(min_should, 1);
  }
  Clause optional{"TRUE"};
  if (min_should > 0) {
    required.push_back(AnyOf(scope, std::move(should), min_should, false));
  } else if (scope.Scored()) {
    AddOptional(scope, should, optional);
    if (optional.ranks || !optional.score.Empty()) {
      required.push_back(std::move(optional));
    }
  }
  return AllOf(scope, std::move(required));
}

Clause TranslateQuery(JsonValue value, const Scope& scope) {
  Clause out;
  for (auto entry : Object(value, "query")) {
    if (!out.sql.empty()) {
      Fail("a query must have exactly one clause");
    }
    const auto key = Key(entry);
    if (key == "match_all") {
      double boost = 1;
      for (auto param : Object(Value(entry), "match_all")) {
        if (const auto name = Key(param); name != "boost") {
          Fail(absl::StrCat("[match_all] parameter [", name,
                            "] is not supported yet"));
        }
        boost = ReadBoost(Value(param), "match_all");
      }
      out = ColumnClause(scope.Boosted(boost), "TRUE");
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
      out = TranslateIds(Value(entry), scope);
    } else if (key == "prefix" || key == "wildcard") {
      out = TranslatePattern(Value(entry), scope, key == "wildcard");
    } else if (key == "multi_match") {
      out = TranslateMultiMatch(Value(entry), scope);
    } else if (key == "fuzzy") {
      out = TranslateFuzzy(Value(entry), scope);
    } else if (key == "regexp") {
      out = TranslateRegexp(Value(entry), scope);
    } else if (key == "constant_score") {
      out = TranslateConstantScore(Value(entry), scope);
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

struct SortKey {
  std::string name;
  FieldKind kind;
  bool descending;

  Field AsField() const { return {name, kind}; }
};

// "field" | {"field": "desc"} | {"field": {"order": "desc"}}; _score and
// _doc orders are no-ops here (scores are constant).
std::vector<SortKey> ReadSort(JsonValue value, const FieldTypes& fields) {
  std::vector<SortKey> out;
  auto add = [&](std::string_view field, std::string_view order) {
    if (field == "_score" || field == "_doc") {
      return;
    }
    if (order != "asc" && order != "desc") {
      Fail(absl::StrCat("unknown sort order [", order, "]"));
    }
    out.emplace_back(std::string{field}, FindField(fields, field).kind,
                     order == "desc");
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
  return out;
}

struct SentinelTexts {
  std::string_view asc;
  std::string_view desc;
};

SentinelTexts MissingSortValues(const Field& field, const FieldTypes& fields) {
  constexpr SentinelTexts kNull{"null", "null"};
  const auto it = fields.find(field.name);
  if (it == fields.end()) {
    return kNull;
  }
  const std::string_view type = it->second;
  if (type == "integer") {
    return {"2147483647", "-2147483648"};
  }
  if (type == "double" || type == "float") {
    return {R"("Infinity")", R"("-Infinity")"};
  }
  if (field.kind == FieldKind::Text || field.kind == FieldKind::Keyword) {
    return kNull;
  }
  return {"9223372036854775807", "-9223372036854775808"};
}

// Dates sort by the millisecond, as Elasticsearch keeps them: two dates in one
// millisecond leave the order to the next field.
void TranslateSort(std::span<const SortKey> keys, const FieldTypes& fields,
                   SearchRequest& out) {
  for (const auto& key : keys) {
    const auto field = key.AsField();
    const auto name = SqlIdentifier(field.name);
    const bool rounds = field.kind == FieldKind::Date && &key != &keys.back();
    absl::StrAppend(&out.order_by, out.order_by.empty() ? "" : ", ",
                    rounds ? "date_trunc('milliseconds', " : "", name,
                    rounds ? ")" : "", key.descending ? " DESC" : " ASC",
                    " NULLS LAST");
    const auto missing = MissingSortValues(field, fields);
    out.sort_fields.emplace_back(
      field.kind == FieldKind::Boolean ? absl::StrCat(name, "::INTEGER") : name,
      key.descending ? missing.desc : missing.asc,
      field.kind == FieldKind::Number &&
          fields.find(field.name)->second == "float"
        ? duckdb::LogicalTypeId::FLOAT
        : duckdb::LogicalTypeId::INVALID);
  }
}

// The value of a cursor as SQL; nullopt = the document has no value.
std::optional<Operand> ReadCursor(JsonValue value, const SortKey& key,
                                  std::string_view missing, size_t position,
                                  const FieldTypes& fields) {
  constexpr std::string_view kWhat = "search_after";
  const auto field = key.AsField();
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
      text.find_first_not_of("-0123456789") != std::string::npos) {
    const std::string_view number = fields.find(field.name)->second;
    if (number == "long" || number == "integer") {
      Fail(absl::StrCat("Failed to parse search_after value for field [",
                        field.name, "]."));
    }
  }
  if (field.kind == FieldKind::Boolean && (text == "0" || text == "1")) {
    return TextOperand(text == "1" ? "true" : "false", field);
  }
  return type == simdjson::ondemand::json_type::string
           ? TextOperand(text, field)
           : ReadOperand(value, field);
}

std::string TranslateSearchAfter(JsonValue value, std::span<const SortKey> keys,
                                 std::span<const SortField> sorts,
                                 const FieldTypes& fields) {
  std::vector<std::optional<Operand>> cursor;
  size_t count = 0;
  ForEachElement(value, "search_after", [&](JsonValue item) {
    if (count < keys.size()) {
      cursor.push_back(
        ReadCursor(item, keys[count], sorts[count].missing, count, fields));
    }
    ++count;
  });
  if (count == 0) {
    Fail("Values must contains at least one value.");
  }
  if (keys.empty()) {
    Fail("Sort must contain at least one field.");
  }
  if (count != keys.size()) {
    Fail(absl::StrCat("search_after has ", count, " value(s) but sort has ",
                      keys.size(), "."));
  }
  std::string after;
  for (size_t i = keys.size(); i-- > 0;) {
    const auto field = keys[i].AsField();
    const auto name = SqlIdentifier(field.name);
    if (field.kind == FieldKind::Text) {
      Fail(absl::StrCat("[search_after] on the [text] field [", field.name,
                        "] is not supported yet"));
    }
    if (field.kind == FieldKind::Unmapped) {
      Fail(absl::StrCat("No mapping found for [", field.name,
                        "] in order to sort on"),
           "query_shard_exception");
    }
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
  if (agg.kind == Aggregation::Kind::kDateHistogram && agg.interval.empty()) {
    Fail(absl::StrCat("aggregation [", name, "] requires calendar_interval"));
  }
  return agg;
}

float ReadMinScore(std::string_view text) {
  float bound = 0;
  if (!absl::SimpleAtof(text, &bound) || !std::isfinite(bound)) {
    Fail(absl::StrCat(
      "Failed to parse float parameter [min_score] with value [", text, "]"));
  }
  return bound;
}

template<typename F>
bool WriteDslErrors(HttpResponseWriter& writer, F&& translate) {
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
  return body.empty() || WriteDslErrors(writer, [&] {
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
             Fail("unexpected text after the request body",
                  "parsing_exception");
           }
         });
}

void FinishQuery(Clause clause, std::optional<float> min_score,
                 SearchRequest& out) {
  auto& score = clause.score;
  const bool varies =
    !score.varying.empty() || (min_score && !score.rarity.empty());
  if (clause.ranks || (min_score && varies)) {
    clause.sql = RankedSql(clause.sql);
    clause.optional = RankedSql(clause.optional);
  }
  if (min_score) {
    if (clause.ranks || varies) {
      const auto bound = absl::StrCat(
        TotalScoreSql(clause.ranks, varies ? ScoreSql(score) : "0"),
        " >= ", NumberSql(varies ? *min_score : *min_score - score.constant),
        "::FLOAT");
      clause.sql = absl::StrCat("(", SqlWithScores(clause), ") AND ", bound);
      clause.optional.clear();
    } else if (static_cast<float>(score.constant) < *min_score) {
      clause.sql = kMatchNone;
    }
  }
  if (varies) {
    out.score_sql = ScoreSql(score);
    out.score = 0;
  } else {
    out.score = score.constant + score.flat;
  }
  out.where = clause.sql == "TRUE" ? "" : std::move(clause.sql);
  out.optional = std::move(clause.optional);
  out.uses_match = clause.uses_match;
  out.ranks = clause.ranks;
}

template<typename F>
bool ParseQueryBody(std::string_view body, SearchRequest& out,
                    HttpResponseWriter& writer, const Scope& scope,
                    std::optional<float> min_score, bool required, F&& read) {
  bool given = false;
  auto clause = ColumnClause(scope, "TRUE");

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
      clause = TranslateQuery(Value(entry), scope);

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
  FinishQuery(std::move(clause), min_score, out);
  return true;
}

std::string ReadIndexNames(JsonValue value) {
  if (Type(value, "index") == simdjson::ondemand::json_type::string) {
    return String(value, "index");
  }
  std::vector<std::string> names;
  ForEachElement(value, "index", [&](JsonValue name) {
    names.push_back(String(name, "index"));
  });
  return absl::StrJoin(names, ",");
}

// Parameters that change nothing here, and the value that alone keeps it so.
void CheckMsearchParameter(std::string_view key, JsonValue value) {
  constexpr std::string_view kAny;
  static constexpr std::pair<std::string_view, std::string_view> kHints[] = {
    {"preference", kAny},
    {"request_cache", kAny},
    {"allow_partial_search_results", kAny},
    {"ccs_minimize_roundtrips", kAny},
    {"expand_wildcards", kAny},
    {"search_type", "query_then_fetch"},
    {"ignore_unavailable", "false"},
    {"allow_no_indices", "true"},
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
    } else {
      Fail(absl::StrCat("[_mget] document parameter [", key,
                        "] is not supported yet"),
           "parse_exception");
    }
  }
  return doc;
}

}  // namespace

bool ParseMsearchBody(std::string_view body, std::string_view index,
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
    MsearchItem item{.index = std::string{index}};
    const bool ok = ParseBody(header, writer, [&](JsonObject& object) {
      for (auto entry : object) {
        const auto key = Key(entry);
        if (key == "index") {
          item.index = ReadIndexNames(Value(entry));
        } else {
          CheckMsearchParameter(key, Value(entry));
        }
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
            out.emplace(name, type);
          }
        }
      }
    }
  } catch (const std::exception&) {
    return false;
  }
  return true;
}

bool ParseSearchBody(std::string_view body, const FieldTypes& fields,
                     SearchRequest& out, HttpResponseWriter& writer) {
  const Scope scope{
    .fields = fields, .index = out.index, .lookups = &out.lookups};
  auto clause = ColumnClause(scope, "TRUE");
  std::optional<float> min_score;
  const bool ok = ParseBody(body, writer, [&](JsonObject& object) {
    std::vector<SortKey> sort;
    std::string search_after;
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
        clause = TranslateQuery(query, scope);
      } else if (key == "aggs" || key == "aggregations") {
        for (auto agg : Object(Value(entry), key)) {
          out.aggs.push_back(TranslateAggregation(Key(agg), Value(agg)));
        }
      } else if (key == "min_score") {
        min_score = ReadMinScore(Text(Value(entry), key));
        out.has_min_score = true;
      } else if (key == "size") {
        out.size = Int(Value(entry), "size");
      } else if (key == "from") {
        out.from = Int(Value(entry), "from");
      } else if (key == "sort") {
        sort = ReadSort(Value(entry), fields);
      } else if (key == "search_after") {
        std::string_view raw;
        if (Value(entry).raw_json().get(raw) != simdjson::SUCCESS) {
          Fail("malformed [search_after]");
        }
        search_after = raw;
      } else if (key == "_source") {
        ReadSourceFilter(Value(entry), out.source);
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
    TranslateSort(sort, fields, out);
    if (!search_after.empty()) {
      utils::JsonParser json;
      JsonValue values;
      if (json.Parse(search_after) != simdjson::SUCCESS ||
          json.Document().get_value().get(values) != simdjson::SUCCESS) {
        Fail("malformed [search_after]");
      }
      out.after = TranslateSearchAfter(values, sort, out.sort_fields, fields);
    }
  });
  if (!ok) {
    return false;
  }
  FinishQuery(std::move(clause), min_score, out);
  if (out.size < 0 || out.from < 0) {
    WriteError(writer, HttpStatus::BadRequest, "illegal_argument_exception",
               "[size] and [from] must be non-negative");
    return false;
  }
  if (!out.after.empty() && out.from != 0) {
    WriteError(writer, HttpStatus::BadRequest,
               "action_request_validation_exception",
               "Validation Failed: 1: [from] parameter must be set to 0 when "
               "[search_after] is used;");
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
  return true;
}

bool TranslateStoredQuery(std::string_view query_json, const FieldTypes& fields,
                          SearchRequest& out, HttpResponseWriter& writer) {
  return query_json.empty() || WriteDslErrors(writer, [&] {
           utils::JsonParser json;
           JsonValue query;
           if (json.Parse(query_json) != simdjson::SUCCESS ||
               json.Document().get_value().get(query) != simdjson::SUCCESS) {
             Fail("malformed scroll id", "search_context_missing_exception");
           }
           FinishQuery(TranslateQuery(query, {.fields = fields,
                                              .index = out.index,
                                              .lookups = &out.lookups,
                                              .scoring = Scoring::None}),
                       std::nullopt, out);
         });
}

std::string TotalScoreSql(bool ranks, std::string_view score) {
  if (score == "0" || score.empty()) {
    return ranks ? "BM25(t.tableoid)" : "0::FLOAT";
  }
  return absl::StrCat("(", ranks ? "BM25(t.tableoid) + " : "", score,
                      ")::FLOAT");
}

bool ParseCountBody(std::string_view body, const FieldTypes& fields,
                    std::string_view min_score, SearchRequest& out,
                    HttpResponseWriter& writer) {
  std::optional<float> bound;
  if (!min_score.empty() &&
      !WriteDslErrors(writer, [&] { bound = ReadMinScore(min_score); })) {
    return false;
  }
  return ParseQueryBody(body, out, writer,
                        {.fields = fields,
                         .index = out.index,
                         .lookups = &out.lookups,
                         .scoring = bound ? Scoring::Scored : Scoring::None},
                        bound, false,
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
    body, out, writer,
    {.fields = fields,
     .index = out.index,
     .lookups = &out.lookups,
     .scoring = Scoring::None},
    std::nullopt, true, [&](std::string_view key, JsonValue value) {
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
  return ParseQueryBody(
    body, out, writer,
    {.fields = fields, .index = out.index, .lookups = &out.lookups},
    std::nullopt, true, [](std::string_view, JsonValue) { return false; });
}

}  // namespace sdb::network::http::es
