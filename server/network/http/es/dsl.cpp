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
#include <absl/strings/str_format.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <absl/strings/substitute.h>
#include <fast_float/fast_float.h>
#include <re2/re2.h>
#include <simdjson.h>

#include <cmath>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/utf8_character_utils.hpp>
#include <optional>
#include <ranges>
#include <span>
#include <string_view>

#include "connector/functions/es.h"
#include "connector/functions/es_analyzer.h"
#include "connector/functions/es_common.h"
#include "connector/functions/es_geo.h"
#include "connector/functions/es_ip.h"
#include "connector/functions/es_mapping.h"
#include "connector/functions/es_number.h"
#include "connector/functions/es_vector.h"
#include "network/http/common.h"
#include "network/http/es/common.h"
#include "network/http/es/dsl_error.h"
#include "network/http/es/indices.h"
#include "network/http/es/lucene_query.h"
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
  std::string_view ignore_above;
  std::string_view format;      // of a date
  bool in_format = false;       // the query names it
  std::string_view dictionary;  // of a text
  bool indexed = false;         // the index answers and scores a comparison
  bool flat = false;            // a match scores no more than its boost
  double factor = 0;            // of a scaled_float
  // The value that every document has, empty = there is none yet.
  std::string_view constant;
};

FieldKind KindOf(std::string_view type) {
  if (type == "text" || type == "match_only_text") {
    return FieldKind::Text;
  }
  if (type == "keyword" || type == "wildcard" || type == "constant_keyword") {
    return FieldKind::Keyword;
  }
  if (type == "boolean") {
    return FieldKind::Boolean;
  }
  if (type == "date" || type == "date_nanos") {
    return FieldKind::Date;
  }
  if (type == "ip") {
    return FieldKind::Ip;
  }
  if (type == "binary") {
    return FieldKind::Binary;
  }
  if (type == "geo_point") {
    return FieldKind::Geo;
  }
  if (type == connector::kEsVectorType) {
    return FieldKind::Vector;
  }
  return FieldKind::Number;
}

const std::string* FindDisabled(const FieldTypes& fields,
                                std::string_view name) {
  const auto it = fields.find(connector::EsTopName(name));
  return it != fields.end() && it->second.type == connector::kEsDisabledType
           ? &it->first
           : nullptr;
}

[[noreturn]] void RefuseDisabled(std::string_view name, std::string_view top) {
  Fail(absl::StrCat("field [", name,
                    "] cannot be searched, sorted or aggregated: [", top,
                    "] holds objects, arrays or dotted names, which are stored "
                    "in _source only yet"));
}

// For a pattern that can stand for something in an object.
void RefuseReached(const FieldTypes& fields, std::string_view pattern) {
  const auto prefix = pattern.substr(0, pattern.find('*'));
  for (const auto& [name, type] : fields) {
    const auto path = absl::StrCat(name, ".");
    if (type.type == connector::kEsDisabledType &&
        (path.starts_with(prefix) || prefix.starts_with(path))) {
      RefuseDisabled(pattern, name);
    }
  }
}

Field FindField(const FieldTypes& fields, std::string_view name) {
  if (const auto* top = FindDisabled(fields, name)) {
    RefuseDisabled(name, *top);
  }
  const auto it = fields.find(name);
  if (it != fields.end() && !it->second.target.empty()) {
    auto target = FindField(fields, it->second.target);
    target.name = name;
    return target;
  }
  Field field{.name = name, .column = SqlIdentifier(name)};
  if (name == "_id") {
    field.type = "keyword";
  } else if (it != fields.end()) {
    field.type = it->second.type;
    field.ignore_above = it->second.ignore_above;
    field.format = field.type == "date_nanos" && it->second.format.empty()
                     ? connector::kEsNanosFormat
                     : std::string_view{it->second.format};
    field.dictionary = it->second.dictionary;
    field.factor = it->second.scaling_factor;
    field.indexed = it->second.indexed && field.kind != FieldKind::Boolean &&
                    (it->second.column.empty() || !field.ignore_above.empty());
    if (field.type == "constant_keyword") {
      field.constant = it->second.value;
      field.column = absl::StrCat(
        "CAST(", field.constant.empty() ? "NULL" : SqlLiteral(field.constant),
        " AS VARCHAR)");
    } else if (!it->second.column.empty()) {
      field.column = SqlIdentifier(it->second.column);
    }
  }
  if (!field.type.empty()) {
    field.kind = KindOf(field.type);
    field.flat = field.type == "match_only_text" || field.type == "wildcard" ||
                 field.type == "constant_keyword";
  }
  if (field.kind == FieldKind::Geo) {
    field.sql = connector::EsLatitudeSql(field.column);
    return field;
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
  // Of a comparison for equality, empty = one with the values between.
  std::string term = {};
  // Why only a term can look for it.
  std::string refused = {};
  // Of an ip; `first` and `last` are then its places in the order.
  std::optional<connector::EsIpRange> ip = {};

  const std::string& Term() const { return term.empty() ? first : term; }
  bool IsTerm() const { return !term.empty() || first == last; }
};

Operand ExactOperand(std::string literal) {
  return {literal, std::move(literal)};
}

Operand JsonOperand(std::string_view json, const Field& field) {
  const bool as_text =
    field.kind == FieldKind::Text || field.kind == FieldKind::Keyword;
  return ExactOperand(as_text ? SqlLiteral(json) : std::string{json});
}

connector::EsDateFormat ParseFormat(std::string_view format) {
  try {
    return connector::EsDateFormat{format};
  } catch (const irs::SqlException& error) {
    Fail(error.error().errmsg);
  }
}

std::optional<connector::EsDate> ReadDate(std::string_view text,
                                          const Field& field) {
  return ParseFormat(field.format).ReadQuery(text);
}

std::string NanosSql(int64_t value) {
  return absl::StrCat("make_timestamp_ns(", value, ")");
}

std::string DateLiteral(duckdb::timestamp_t value) {
  return absl::StrCat("TIMESTAMP ",
                      SqlLiteral(duckdb::Timestamp::ToString(value)));
}

bool IsNanos(const Field& field) { return field.type == "date_nanos"; }

Operand NanosOperand(std::string_view text, const connector::EsNanos& date) {
  const auto literal = [&](absl::int128 value) {
    if (const auto problem = connector::EsNanosProblem(value);
        !problem.empty()) {
      Fail(absl::StrCat("failed to create query: date[", text, "] ", problem),
           "query_shard_exception");
    }
    return NanosSql(static_cast<int64_t>(value));
  };
  return {literal(date.first), literal(date.last)};
}

Operand DateOperand(std::string_view text, const Field& field) {
  const auto refuse = [&] {
    Fail(absl::StrCat(
           "failed to parse date field [", text, "] with format [",
           field.format.empty() ? connector::kEsDateFormat : field.format, "]"),
         "parse_exception");
  };
  if (IsNanos(field)) {
    const auto date = ParseFormat(field.format).ReadNanos(text);
    if (!date) {
      refuse();
    }
    return NanosOperand(text, *date);
  }
  const auto date = ReadDate(text, field);
  if (!date) {
    refuse();
  }
  return {DateLiteral(date->first), DateLiteral(date->last)};
}

constexpr std::string_view kInfinite = "'Infinity'::FLOAT";

bool IsWhole(const Field& field) {
  return field.type == "long" || field.type == "integer" ||
         field.type == "short" || field.type == "byte";
}

std::string DoubleSql(double value) {
  return absl::StrCat(connector::EsShortText(value), "::DOUBLE");
}

std::string FloatSql(double value) {
  return std::isfinite(value)
           ? absl::StrCat(connector::EsShortText(value), "::FLOAT")
         : value < 0 ? "'-Infinity'::FLOAT"
                     : std::string{kInfinite};
}

// Compares with the values that a scaled_float has: multiples of 1 / factor.
Operand ScaledOperand(double value, const Field& field) {
  const auto stored = [&](double whole) {
    constexpr double kLimit = 0x1p63;
    return DoubleSql(std::clamp(whole, -kLimit, kLimit) / field.factor);
  };
  const auto exact = *connector::ReadEsDecimal(connector::EsShortText(value));
  const auto factor =
    *connector::ReadEsDecimal(connector::EsShortText(field.factor));
  double scaled = 0;
  std::ignore = absl::SimpleAtod(
    absl::StrCat(exact.negative ? "-" : "", exact.digits * factor.digits, "e",
                 exact.exponent + factor.exponent),
    &scaled);
  const auto below = std::floor(scaled);
  return {.first = stored(std::ceil(scaled)),
          .last = stored(below),
          .term = stored(scaled - below < 0.5 ? below : below + 1)};
}

// Of a number as text or JSON.
Operand NumberOperand(std::string_view text, const Field& field) {
  if (field.type == "half_float" || field.type == "scaled_float") {
    double value = 0;
    std::ignore = absl::SimpleAtod(text, &value);
    if (field.factor != 0) {
      return ScaledOperand(value, field);
    }
    const auto exact = FloatSql(static_cast<float>(value));
    return {exact, exact, FloatSql(connector::ToEsHalfFloat(value))};
  }
  auto out = ExactOperand(std::string{text});
  if (field.type == "unsigned_long") {
    const auto decimal = connector::ReadEsDecimal(text);
    if (!decimal) {
      return out;
    }
    const auto literal = [](absl::int128 value) {
      return absl::StrCat(std::clamp<absl::int128>(
        value, -1, absl::int128{std::numeric_limits<uint64_t>::max()} + 1));
    };
    out = {.first = literal(decimal->Ceil()),
           .last = literal(decimal->Floor())};
    // Elasticsearch finds a number with a fraction or an exponent in no field.
    out.term = text.find_first_of(".eE") == std::string_view::npos
                 ? out.first
                 : literal(-1);
  } else if (IsWhole(field)) {
    double value = 0;
    std::ignore = absl::SimpleAtod(text, &value);
    const bool is_long = field.type == "long";
    const auto most = is_long ? 0x1p63 : 0x1p31;
    if (value >= most || value < -most) {
      // The largest long is a double too large by one.
      if (int64_t whole = 0; !is_long || !absl::SimpleAtoi(text, &whole)) {
        out.refused = absl::StrCat("failed to create query: Value [", text,
                                   "] is out of range for ",
                                   is_long ? "a long" : "an integer");
      }
    }
  }
  return out;
}

void RequireValue(const Operand& operand) {
  if (!operand.refused.empty()) {
    Fail(operand.refused, "query_shard_exception");
  }
}

std::string IpKeySql(absl::uint128 address) {
  return absl::StrCat(address, "::UHUGEINT");
}

// An address or the ones that start with a prefix, nullopt = it is none.
std::optional<connector::EsIpRange> ReadIpRange(std::string_view text) {
  const std::vector<std::string_view> parts = absl::StrSplit(text, '/');
  const auto address = connector::ReadEsIp(parts.front());
  if (!address || parts.size() > 2) {
    return std::nullopt;
  }
  if (parts.size() == 1) {
    return connector::EsIpRange{*address, *address};
  }
  const bool v4 = !absl::StrContains(parts.front(), ':');
  const int bits = v4 ? 32 : 128;
  int prefix = 0;
  if (!absl::SimpleAtoi(parts.back(), &prefix) || prefix < 0 || prefix > bits) {
    Fail(absl::StrCat("failed to create query: Illegal prefix length [",
                      parts.back(), "] in [", text,
                      "]. Must be 0-32 for IPv4 ranges, 0-128 for IPv6 ranges"),
         "query_shard_exception");
  }
  if (!v4 && (*address >> 32) == 0xffff) {
    Fail(absl::StrCat("failed to create query: CIDR notation is not allowed ",
                      "with IPv6-mapped IPv4 address [", parts.front(), "]"),
         "query_shard_exception");
  }
  const auto rest = prefix == bits
                      ? absl::uint128{0}
                      : absl::Uint128Max() >> (128 - (bits - prefix));
  return connector::EsIpRange{*address & ~rest, *address | rest};
}

Operand IpOperand(std::string_view text) {
  const auto refused = absl::StrCat("failed to create query: '", text,
                                    "' is not an IP string literal.");
  const auto range = ReadIpRange(text);
  if (!range) {
    Fail(refused, "query_shard_exception");
  }
  return {
    .first = IpKeySql(range->first),
    .last = IpKeySql(range->last),
    .term = range->first == range->last ? connector::EsIpSql(range->first)
                                        : std::string{},
    .refused = absl::StrContains(text, '/') ? refused : std::string{},
    .ip = range,
  };
}

[[noreturn]] void RefuseExact(const Field& field) {
  if (field.kind == FieldKind::Vector) {
    Fail(absl::StrCat("Field [", field.name, "] of type [", field.type,
                      "] doesn't support exact and range queries"),
         "query_shard_exception");
  }
  Fail(absl::StrCat("failed to create query: Geometry fields do not support "
                    "exact searching, use dedicated geometry queries instead: "
                    "[",
                    field.name, "]"),
       "query_shard_exception");
}

Operand TextOperand(std::string_view text, const Field& field) {
  if (field.kind == FieldKind::Ip) {
    return IpOperand(text);
  }
  if (field.kind == FieldKind::Binary) {
    Fail("failed to create query: Binary fields do not support searching",
         "query_shard_exception");
  }
  if (field.kind == FieldKind::Geo || field.kind == FieldKind::Vector) {
    RefuseExact(field);
  }
  if (field.kind == FieldKind::Date) {
    return DateOperand(text, field);
  }
  if (field.kind == FieldKind::Number) {
    const auto number = absl::StripAsciiWhitespace(text);
    if (duckdb::TextParse::DecimalSyntax(number.data(), number.size(), '.')) {
      auto operand = NumberOperand(number, field);
      const bool is_long = field.type == "long";
      if (number.size() != text.size() &&
          (is_long || field.type == "unsigned_long")) {
        operand.term = "-1";
        operand.refused = absl::StrCat(
          "failed to create query: For input string: \"", text, "\"");
        if (is_long) {
          RequireValue(operand);
        }
      }
      return operand;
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

constexpr std::string_view kEpochMillis = "epoch_millis";

// The date as a query names its format.
Field InFormat(Field field, std::string_view format) {
  field.format = format;
  field.in_format = true;
  return field;
}

Operand JsonNumberOperand(JsonValue value, const Field& field) {
  const auto token = absl::StripTrailingAsciiWhitespace(value.raw_json_token());
  if (IsNanos(field) && absl::StrContains(token, '.')) {
    Fail(absl::StrCat("failed to parse date field [", token,
                      "]: a number is in whole milliseconds"),
         "parse_exception");
  }
  if (field.kind == FieldKind::Date) {
    return DateOperand(token,
                       field.in_format ? field : InFormat(field, kEpochMillis));
  }
  if (field.kind == FieldKind::Ip || field.kind == FieldKind::Binary ||
      field.kind == FieldKind::Geo || field.kind == FieldKind::Vector) {
    return TextOperand(token, field);
  }
  if (value.get_number().error() != simdjson::SUCCESS &&
      !IsJsonInteger(token)) {
    Fail(absl::StrCat("malformed number for [", field.name, "]"),
         "parsing_exception");
  }
  return field.kind == FieldKind::Number ? NumberOperand(token, field)
                                         : JsonOperand(token, field);
}

Operand ReadOperand(JsonValue value, const Field& field) {
  switch (Type(value, field.name)) {
    case simdjson::ondemand::json_type::string:
      return TextOperand(String(value, field.name), field);
    case simdjson::ondemand::json_type::number:
      return JsonNumberOperand(value, field);
    case simdjson::ondemand::json_type::boolean: {
      bool v = false;
      if (value.get_bool().get(v) != simdjson::SUCCESS) {
        Fail(absl::StrCat("malformed value for [", field.name, "]"));
      }
      if (field.kind == FieldKind::Number || field.kind == FieldKind::Ip ||
          field.kind == FieldKind::Binary || field.kind == FieldKind::Geo ||
          field.kind == FieldKind::Vector) {
        return TextOperand(v ? "true" : "false", field);
      }
      return JsonOperand(v ? "true" : "false", field);
    }
    default:
      Fail(absl::StrCat("[", field.name,
                        "] must be a string, a number or a boolean"));
  }
}

// The weight of a keyword term, by its place in Lookups::terms.
struct Rarity {
  double boost = 1;
  size_t term = 0;
};

// A clause that adds to the score of the hits it matches.
struct Option {
  std::string sql;
  double constant = 0;
  std::vector<Rarity> rarity;
};

// What the clauses over columns add to the score of a hit; the full-text ones
// score in the index.
struct Score {
  double constant = 0;
  // Differs between hits, as SQL.
  std::string varying;
  // Of the keyword terms every hit has. Counting their documents takes a scan,
  // so where it cannot change the order of the hits `flat` stands for it.
  std::vector<Rarity> rarity;
  double flat = 0;
  // What varies, if that is no more than these: a hit matches exactly one of
  // them if they are exclusive, and at least one if `any` is their OR.
  std::vector<Option> options = {};
  bool exclusive = false;
  std::string any = {};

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
  // The value a keyword clause compares with, empty for other clauses.
  std::string value = {};
  // An OR whose branches an OR around it would take for its own.
  bool open_or = false;
  // The index would score the clause, which is over columns.
  bool indexed = false;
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
    const bool alone = sum.varying.empty();
    sum.options = alone ? std::move(score.options) : std::vector<Option>{};
    sum.exclusive = score.exclusive;
    sum.any = std::move(score.any);
    AddTerm(sum.varying, score.varying);
  }
  absl::c_move(score.rarity, std::back_inserter(sum.rarity));
}

// These comments mark the places for the rarity of a term.
std::string RarityMark(size_t term) {
  return absl::StrCat("/*'\"rarity", term, "*/");
}

std::string ScoreSql(const Score& score) {
  std::string sum;
  if (score.constant != 0) {
    sum = NumberSql(score.constant);
  }
  if (!score.varying.empty()) {
    AddTerm(sum, score.varying);
  }
  for (const auto& [boost, term] : score.rarity) {
    AddTerm(
      sum, absl::StrCat(boost == 1 ? "" : absl::StrCat(NumberSql(boost), " * "),
                        RarityMark(term)));
  }
  return sum.empty() ? "0" : sum;
}

// Only a query that the index scores needs the clauses that must not score kept
// out of that, and it is known last: these comments mark the places. Their
// quotes make them comments that no value and no name can contain.
constexpr std::string_view kUnscored = "/*'\"unscored*/";
// Of an OR whose options split the hits by score.
constexpr std::string_view kAnyOption = "/*'\"any*/";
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

void MarkIndexed(Clause& clause, bool indexed) {
  clause.indexed = indexed;
  if (indexed) {
    clause.sql = absl::StrCat("(", clause.sql, ")", kUnscored);
  }
}

bool IsConstant(const Field& field) { return field.type == "constant_keyword"; }

Clause ConstantClause(const Scope& scope, const Field& field, bool matches) {
  return matches && !field.constant.empty() ? ColumnClause(scope, "TRUE")
                                            : Clause{std::string{kMatchNone}};
}

bool HasConstant(const Field& field, const Operand& value) {
  return value.first == SqlLiteral(field.constant);
}

Clause FieldClause(const Scope& scope, const Field& field, std::string sql,
                   bool uses_match) {
  if (field.kind == FieldKind::Unmapped) {
    return {std::string{kMatchNone}, false};
  }
  if (scope.negated) {
    absl::StrAppend(&sql, " AND ", field.sql, " IS NOT NULL");
  }
  if (!uses_match) {
    auto out = ColumnClause(scope, std::move(sql));
    MarkIndexed(out, field.indexed);
    return out;
  }
  return {.sql = std::move(sql), .uses_match = true, .ranks = scope.Scored()};
}

// An ignored value has to miss: a column without an index is compared as it is,
// so that the scan can use the comparison, and the literal is what gets
// checked.
std::string EqualitySql(const Field& field, const std::string& literal) {
  if (field.indexed) {
    return absl::StrCat(field.sql, " = ", literal);
  }
  auto sql = absl::StrCat(field.column, " = ", literal);
  if (!field.ignore_above.empty()) {
    absl::StrAppend(&sql, " AND sdb_es_keyword(", literal, ", ",
                    field.ignore_above, ") IS NOT NULL");
  }
  return sql;
}

// The rows of a statement, or null in the pass that finds out it is needed.
const LookupRows* Lookup(Lookups& lookups, std::string sql) {
  const auto it = lookups.found.find(sql);
  if (it != lookups.found.end()) {
    return &it->second;
  }
  lookups.wanted.insert(std::move(sql));
  return nullptr;
}

const LookupRows* Lookup(const Scope& scope, std::string sql) {
  return Lookup(*scope.lookups, std::move(sql));
}

// The filters of an analyzer follow its tokenizer in the name.
bool HasFilter(const Field& field, std::string_view filter) {
  return absl::c_linear_search(absl::StrSplit(field.dictionary, '_'), filter);
}

// The words of the text as the index has them. The analyzers that every index
// has run here, a statement asks for the others.
std::vector<std::string> Analyze(const Scope& scope, const Field& field,
                                 std::string_view text) {
  if (field.dictionary != connector::kEsStandardDictionary) {
    const auto* const rows = Lookup(
      scope, absl::StrCat("SELECT unnest(ts_lexize(",
                          SqlLiteral(absl::StrCat(connector::kEsSchema, ".",
                                                  field.dictionary)),
                          ", ", SqlLiteral(text), "))"));
    if (rows == nullptr) {
      return {std::string{text}};
    }
    return *rows |
           std::views::transform([](const auto& row) { return row[0]; }) |
           std::ranges::to<std::vector>();
  }
  const auto tokenizer = irs::analysis::TextTokenizer::Make(
    {}, {.input = duckdb::LogicalTypeId::VARCHAR,
         .cache = irs::Runtime::Get().Db().GetSharedObjectCache()});
  irs::ValueAnalyzer analyzer;
  irs::ValueTokens<> tokens;
  analyzer.Analyze(*tokenizer, duckdb::string_t::Unsafe(text), tokens);
  return tokens.terms() | std::views::transform([](duckdb::string_t word) {
           return std::string{word.AsView()};
         }) |
         std::ranges::to<std::vector>();
}

// A term as the index has it, for the clauses that Elasticsearch normalizes but
// doesn't split into words.
std::string NormalizedTerm(const Scope& scope, const Field& field,
                           std::string_view term) {
  if (field.kind != FieldKind::Text) {
    return std::string{term};
  }
  std::string out{term};
  if (HasFilter(field, "lowercase")) {
    out.clear();
    for (const auto cp : ToCodePoints(term)) {
      AppendCodePoint(out, irs::utf8_utils::CharToLowerSimple(cp));
    }
  }
  if (HasFilter(field, "asciifolding") &&
      !absl::c_all_of(out, absl::ascii_isascii)) {
    const auto* const rows = Lookup(
      scope, absl::StrCat("SELECT sdb_es_ascii_fold(", SqlLiteral(out), ")"));
    return rows == nullptr ? out : rows->front()[0];
  }
  return out;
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

// A string is the cheapest query of any of its words to plan, but with one of
// these characters it could be an expression.
bool IsPlainText(std::string_view text) {
  return text.find_first_of("(:'[+-") == std::string_view::npos;
}

// The engine counts a word once however often the query repeats it, so the
// repeated ones follow in queries of their own.
std::string TextQuery(const Scope& scope, const Field& field,
                      std::string_view text, TextMatch match) {
  const std::string_view query = match == TextMatch::Phrase ? "ts_phrase("
                                 : match == TextMatch::All  ? "plainto_tsquery("
                                                            : "ts_tokenize(";
  auto sql = absl::StrCat(query, SqlLiteral(text), ")");
  const bool plain = match == TextMatch::Any && IsPlainText(text);
  if (!scope.Scored() || match == TextMatch::Phrase) {
    return plain ? SqlLiteral(text) : sql;
  }
  auto words = Analyze(scope, field, text);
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
    return plain ? SqlLiteral(text) : sql;
  }
  for (const auto& repeat : repeats) {
    absl::StrAppend(&sql, ", ", query, SqlLiteral(repeat), ")");
  }
  return absl::StrCat(match == TextMatch::All ? "ts_all([" : "ts_any([", sql,
                      "])");
}

// Marks a boost, which a statement that needs no scores can do without.
constexpr std::string_view kBoost = "/*'\"boost*/";

std::string FlatScore(double boost) {
  return absl::StrCat(kBoost, "::score('constant(", NumberSql(boost), ")')");
}

std::string BoostSql(const Scope& scope, const Field& field) {
  if (field.flat) {
    return scope.Scored() ? FlatScore(scope.boost) : "";
  }
  return scope.Scored() || scope.negated
           ? absl::StrCat(scope.Scored() ? kBoost : "", "::boost(",
                          NumberSql(kScoreFactor * scope.boost), ")")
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
  if (match == TextMatch::Phrase && Analyze(scope, field, text).empty()) {
    return {std::string{kMatchNone}};
  }
  const auto query = TextQuery(scope, field, text, match);
  const bool plain = query.starts_with('\'') && !field.flat;
  const auto boost = BoostSql(scope, field);
  return FieldClause(scope, field,
                     absl::StrCat("(", field.sql, " @@ ", query,
                                  plain ? boost : "", ")", plain ? "" : boost),
                     /*uses_match=*/true);
}

std::string BetweenSql(const Field& field, const Operand& value) {
  return value.ip ? connector::EsIpRangeSql(field.sql, *value.ip)
                  : absl::StrCat(field.sql, " BETWEEN ", value.first, " AND ",
                                 value.last);
}

Clause EqualityClause(const Scope& scope, const Field& field,
                      const Operand& value) {
  if (IsConstant(field)) {
    return ConstantClause(scope, field, HasConstant(field, value));
  }
  const auto& name = field.sql;
  const auto sql = value.IsTerm() ? EqualitySql(field, value.Term())
                                  : BetweenSql(field, value);
  auto out = FieldClause(scope, field, sql, /*uses_match=*/false);
  const bool rarity =
    field.kind == FieldKind::Boolean ||
    (field.kind == FieldKind::Keyword && field.name != "_id" && !field.flat);
  if (rarity && scope.Scored()) {
    auto& terms = scope.lookups->terms;
    out.score = {.rarity = {{scope.boost, terms.size()}}, .flat = scope.boost};
    terms.emplace_back(name, sql);
    if (field.kind == FieldKind::Keyword) {
      out.value = value.first;
    }
  }
  return out;
}

Clause TranslateQuery(JsonValue value, const Scope& scope);
Clause AllOf(const Scope& scope, std::vector<Clause> clauses);
Clause AnyOf(const Scope& scope, std::vector<Clause> clauses, int64_t min_match,
             bool best);

// The type of a field whose terms a clause cannot search is an error.
void RequireTerms(const Scope& scope, const Field& field, std::string_view what,
                  std::string_view kinds) {
  if (field.kind == FieldKind::Text ||
      (field.kind == FieldKind::Keyword && field.name != "_id")) {
    return;
  }
  Fail(absl::StrCat("Can only use ", what, " queries on ", kinds,
                    " fields - not on [", field.name, "] which is of type [",
                    field.name == "_id" ? field.name : field.type, "]"),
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
    absl::StrCat("(", field.sql, " @@ ts_any([", query, "]))",
                 field.flat && scope.Scored() ? "::merge('max')" : "",
                 BoostSql(scope, field)),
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
  const auto name = field.sql;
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
  const bool weighed = scope.Scored() && !field.flat;
  if (weighed && absl::c_any_of(*terms, [&](const auto& row) {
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
      if (weighed) {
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
  for (const auto& word : Analyze(scope, field, text)) {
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
  return FuzzyClause(scope.Boosted(boost), field, *word, options);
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
  return FieldClause(within, field,
                     absl::StrCat("(", field.sql, " @@ ts_any(ts_tokenize([",
                                  SqlLiteral(term->text), "], 'keyword')))",
                                  BoostSql(within, field)),
                     /*uses_match=*/true);
}

constexpr size_t kMaxTerms = 65536;

std::string AnyValue(const Field& field, std::span<const Operand> values) {
  std::vector<std::string_view> exact;
  std::vector<std::string> options;
  for (const auto& value : values) {
    if (value.IsTerm()) {
      exact.push_back(value.Term());
    } else {
      options.push_back(BetweenSql(field, value));
    }
  }
  if (!exact.empty()) {
    options.push_back(
      absl::StrCat(field.indexed ? field.sql : field.column, " IN (",
                   absl::StrJoin(exact, ", "), ")",
                   field.indexed || field.ignore_above.empty()
                     ? ""
                     : absl::StrCat(" AND ", field.sql, " IS NOT NULL")));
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
                        ? ExactOperand(SqlLiteral(Text(term, "terms")))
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
  absl::c_for_each(terms, [&](const Operand& term) {
    if (!term.ip) {
      RequireValue(term);
    }
    if (field->type == "half_float" && term.term == kInfinite) {
      Fail("failed to create query: [half_float] supports only finite values",
           "query_shard_exception");
    }
  });
  absl::c_sort(terms, [](const Operand& a, const Operand& b) {
    return a.first < b.first;
  });
  terms.erase(std::unique(terms.begin(), terms.end(),
                          [](const Operand& a, const Operand& b) {
                            return a.first == b.first && a.last == b.last &&
                                   a.term == b.term;
                          }),
              terms.end());
  const auto within = scope.Boosted(boost);

  if (IsConstant(*field)) {
    return ConstantClause(within, *field,
                          absl::c_any_of(terms, [&](const Operand& term) {
                            return HasConstant(*field, term);
                          }));
  }
  if (field->kind != FieldKind::Text) {
    return FieldClause(within, *field, AnyValue(*field, terms),
                       /*uses_match=*/false);
  }
  const auto list =
    absl::StrJoin(terms, ", ", [](std::string* out, const Operand& term) {
      absl::StrAppend(out, term.first);
    });
  return FieldClause(
    within, *field,
    absl::StrCat("(", field->sql, " @@ ts_any(ts_tokenize([", list,
                 "], 'keyword')))",
                 !scope.Scored() || terms.size() == 1 ? "" : "::merge('max')",
                 scope.Scored() ? FlatScore(within.boost) : ""),
    /*uses_match=*/true);
}

Clause ExistsClause(const Scope& scope, std::string_view name) {
  if (name == "_id") {
    return ColumnClause(scope, "TRUE");
  }

  if (name.front() == '_' || absl::StrContains(name, '*')) {
    Fail(absl::StrCat("[exists] on [", name, "] is not supported yet"));
  }
  const auto field = FindField(scope.fields, name);
  if (field.kind == FieldKind::Unmapped || field.kind == FieldKind::Binary) {
    return {std::string{kMatchNone}};
  }
  if (IsConstant(field)) {
    return ConstantClause(scope, field, true);
  }
  const bool scores =
    scope.negated && (field.kind == FieldKind::Text ||
                      (field.kind == FieldKind::Keyword && !field.indexed));
  auto out = ColumnClause(scope, absl::StrCat("(", field.sql, " IS NOT NULL)",
                                              scores ? kNullCheck : ""));
  MarkIndexed(out, field.indexed && !scores);
  return out;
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
  return ExistsClause(scope.Boosted(boost), name);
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
  const auto sql = absl::StrCat(field.sql, " @@ ", query);
  return FieldClause(
    scope, field,
    scope.Scored() && scope.boost != 1
      ? absl::StrCat("(", sql, ")::boost(", NumberSql(scope.boost), ")")
      : sql,
    /*uses_match=*/true);
}

Clause RegexpClause(const Scope& scope, const Field& field,
                    std::string_view regexp) {
  if (IsConstant(field)) {
    return ConstantClause(scope, field,
                          re2::RE2::FullMatch(field.constant, regexp));
  }
  const auto literal = SqlLiteral(regexp);
  if (field.kind == FieldKind::Text) {
    return PatternClause(scope, field,
                         absl::StrCat("ts_regexp(", literal, ")"));
  }
  return FieldClause(
    scope, field,
    absl::StrCat("regexp_full_match(", field.sql, ", ", literal, ")"),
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
                      RegexpToRe2(*pattern, flags, any_case));
}

Clause LikeClause(const Scope& scope, const Field& field,
                  std::string_view pattern, bool wildcard) {
  if (IsConstant(field)) {
    return RegexpClause(
      scope, field,
      absl::StrCat("(?s)", ConvertPattern(pattern, wildcard, kKeywordRegexp)));
  }
  const auto name = field.sql;
  const auto literal = SqlLiteral(
    wildcard ? ConvertPattern(pattern, wildcard, kLike) : std::string{pattern});
  if (field.kind == FieldKind::Text) {
    return PatternClause(
      scope, field,
      absl::StrCat(wildcard ? "ts_like(" : "ts_starts_with(", literal, ")"));
  }
  const auto sql = [&] {
    if (!wildcard) {
      return absl::StrCat("starts_with(", name, ", ", literal, ")");
    }
    return !pattern.empty() &&
               absl::c_all_of(pattern, [](char c) { return c == '*'; })
             ? absl::StrCat(name, " IS NOT NULL")
             : absl::StrCat(name, " LIKE ", literal);
  }();
  return FieldClause(scope, field, sql, /*uses_match=*/false);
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
  RequireTerms(scope, field, what, "keyword, text and wildcard");
  const auto within = scope.Boosted(boost);
  if (any_case) {
    const auto regexp = ConvertPattern(
      *pattern, wildcard,
      field.kind == FieldKind::Text ? kTextRegexp : kKeywordRegexp);
    return RegexpClause(within, field, absl::StrCat("(?is)", regexp));
  }
  return LikeClause(within, field, *pattern, wildcard);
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
    parts.push_back(absl::StrCat("(", SqlWithScores(clause), ")",
                                 !clause.open_or ? ""
                                 : min_match > 1 ? "::merge('default')"
                                 : max
                                   ? absl::StrCat(kBoost, "::merge('default')")
                                   : ""));
  }
  // The planner drops a branch that repeats another one, and its score.
  auto sorted = parts;
  absl::c_sort(sorted);
  const bool repeats =
    scope.Scored() && absl::c_adjacent_find(sorted) != sorted.end();
  return absl::StrCat("(", absl::StrJoin(parts, " OR "), ")",
                      max && sorted.front() != sorted.back()
                        ? absl::StrCat(kBoost, "::merge('max')")
                      : min_match > 1 || (repeats && !max)
                        ? absl::StrCat("::min_match(", min_match, ")")
                        : "");
}

std::string InText(const Scope& scope, std::string_view sql) {
  return absl::StrCat("\"_id\" IN (SELECT \"_id\" FROM ",
                      TextRelation(scope.index), " WHERE ", sql, ")");
}

std::string ColumnSql(const Scope& scope, const Clause& clause) {
  return clause.uses_match ? InText(scope, clause.sql)
                           : absl::StrReplaceAll(clause.sql, {{kUnscored, ""}});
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

// Whether the condition reads the index in a statement of its own.
bool ReadsTwice(std::string_view sql) {
  return absl::StrContains(sql, "(SELECT ");
}

void ReadOptions(const Scope& scope, std::span<const Clause> clauses,
                 Score& score) {
  if (clauses.empty() || absl::c_any_of(clauses, [](const Clause& clause) {
        return clause.uses_match || !clause.score.varying.empty() ||
               ReadsTwice(clause.sql);
      })) {
    return;
  }
  std::vector<std::pair<std::string_view, std::string_view>> values;
  for (const auto& clause : clauses) {
    const auto& rarity = clause.score.rarity;
    score.options.push_back({clause.sql, clause.score.constant, rarity});
    if (!clause.value.empty()) {
      values.emplace_back(scope.lookups->terms[rarity.front().term].column,
                          clause.value);
    }
  }
  absl::c_sort(values);
  score.exclusive = values.size() == clauses.size() &&
                    values.front().first == values.back().first &&
                    absl::c_adjacent_find(values) == values.end();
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
  ReadOptions(scope, clauses, out.score);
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
  out.indexed = !clauses.empty() && absl::c_all_of(clauses, &Clause::indexed);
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
    const bool indexed = absl::c_all_of(clauses, &Clause::indexed);
    std::vector<std::string> options;
    if (!texts.empty()) {
      options.push_back(InText(scope, JoinSql(texts, " OR ")));
    }
    for (const auto& clause : columns) {
      options.push_back(
        absl::StrCat("(", ColumnSql(scope, clause), ")",
                     clause.indexed && !indexed ? kNullCheck : ""));
    }
    out.sql = absl::StrCat("(", absl::StrJoin(options, " OR "), ")");
    MarkIndexed(out, indexed);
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
    if (min_match > 1) {
      out.score.options.clear();
    } else if (out.sql != "TRUE") {
      out.sql = absl::StrCat(kAnyOption, out.sql);
      out.score.any = out.sql;
    }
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
    Fail("[multi_match] without fields is not supported yet");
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

struct Bound {
  Needle value;
  bool inclusive;
};

// Compares a value, or on a text field each term. One bound is given.
Clause RangeClause(const Scope& scope, const Field& field,
                   const std::optional<Bound>& low,
                   const std::optional<Bound>& high) {
  if (field.name == "_id") {
    Fail("Field [_id] of type [_id] does not support range queries",
         "query_shard_exception");
  }
  if (field.kind == FieldKind::Text) {
    const auto term = [&](const std::optional<Bound>& bound) {
      return bound ? SqlLiteral(bound->value.text) : "NULL";
    };
    const auto flag = [](const std::optional<Bound>& bound) {
      return bound && bound->inclusive ? "true" : "false";
    };
    return PatternClause(
      scope, field,
      absl::StrCat("ts_between(", term(low), ", ", term(high), ", ", flag(low),
                   ", ", flag(high), ")::tokenize('keyword')"));
  }
  if (IsConstant(field)) {
    const auto order = [&](const Bound& bound) {
      const std::string_view literal = bound.value.operand.first;
      return field.constant.compare(absl::StrReplaceAll(
        literal.substr(1, literal.size() - 2), {{"''", "'"}}));
    };
    return ConstantClause(
      scope, field,
      (!low || order(*low) >= (low->inclusive ? 0 : 1)) &&
        (!high || order(*high) <= (high->inclusive ? 0 : -1)));
  }
  if (field.kind == FieldKind::Ip) {
    connector::EsIpRange range{0, absl::Uint128Max()};
    if (low) {
      RequireValue(low->value.operand);
      range.first = low->value.operand.ip->first;
    }
    if (high) {
      RequireValue(high->value.operand);
      range.last = high->value.operand.ip->last;
    }
    if ((low && !low->inclusive && range.first++ == absl::Uint128Max()) ||
        (high && !high->inclusive && range.last-- == 0) ||
        range.first > range.last) {
      return {std::string{kMatchNone}};
    }
    return FieldClause(scope, field, connector::EsIpRangeSql(field.sql, range),
                       /*uses_match=*/false);
  }
  const auto& name = field.sql;
  std::vector<std::string> bounds;
  if (low) {
    const auto& operand = low->value.operand;
    RequireValue(operand);
    bounds.push_back(low->inclusive ? absl::StrCat(name, " >= ", operand.first)
                                    : absl::StrCat(name, " > ", operand.last));
  }
  if (high) {
    const auto& operand = high->value.operand;
    RequireValue(operand);
    bounds.push_back(high->inclusive
                       ? absl::StrCat(name, " <= ", operand.last)
                       : absl::StrCat(name, " < ", operand.first));
  }
  return FieldClause(scope, field, absl::StrJoin(bounds, " AND "),
                     /*uses_match=*/false);
}

// {"range": {"field": {"gte": x, "lt": y, ...}}}. The last bound of a side
// counts, null leaves the side open, and an open range finds every value.
Clause TranslateRange(JsonValue value, const Scope& scope) {
  std::optional<Bound> low;
  std::optional<Bound> high;
  double boost = 1;
  std::optional<Field> field;
  std::string format;
  for (auto entry : Object(value, "range")) {
    const auto name = Key(entry);
    if (field) {
      Fail(
        absl::StrCat("[range] query doesn't support multiple fields, found [",
                     field->name, "] and [", name, "]"),
        "parsing_exception");
    }
    field = FindField(scope.fields, name);
    if (field->kind == FieldKind::Geo || field->kind == FieldKind::Vector) {
      RefuseExact(*field);
    }
    auto params = Object(Value(entry), "range");
    bool low_number = false;
    bool high_number = false;
    for (auto param : params) {
      const auto key = Key(param);
      if (key == "format") {
        format = String(Value(param), "format");
      } else if (key.starts_with('g') || key.starts_with('l')) {
        auto bound = Value(param);
        (key.starts_with('g') ? low_number : high_number) =
          Type(bound, "range") == simdjson::ondemand::json_type::number;
      }
    }
    // A bound that is a number makes the other one milliseconds too.
    if (format.empty() && field->kind == FieldKind::Date &&
        (low_number || high_number)) {
      format = kEpochMillis;
    }
    if (!format.empty()) {
      field = InFormat(*std::move(field), format);
    }
    if (params.reset().error() != simdjson::SUCCESS) {
      Fail("malformed [range]");
    }
    for (auto param : params) {
      const auto key = Key(param);
      auto operand = Value(param);
      if (key == "format") {
        continue;
      }
      if (key == "boost") {
        boost = ReadBoost(operand, "range");
        continue;
      }
      const bool below = key == "lt" || key == "lte";
      if (!below && key != "gt" && key != "gte") {
        Fail(
          absl::StrCat("[range] parameter [", key, "] is not supported yet"));
      }
      auto& bound = below ? high : low;
      if (Type(operand, "range") == simdjson::ondemand::json_type::null) {
        bound.reset();
        continue;
      }
      bound = {ReadNeedle(operand, *field), key.ends_with('e')};
    }
  }
  if (!field) {
    Fail("[range] requires a field");
  }
  const auto within = scope.Boosted(boost);
  return low || high ? RangeClause(within, *field, low, high)
                     : ExistsClause(within, field->name);
}

struct DistanceUnit {
  double meters;
  std::array<std::string_view, 3> names;
};

constexpr auto kDistanceUnits = std::to_array<DistanceUnit>({
  {0.0254, {"in", "inch"}},
  {0.9144, {"yd", "yards"}},
  {0.3048, {"ft", "feet"}},
  {1000, {"km", "kilometers"}},
  {1852, {"NM", "nmi", "nauticalmiles"}},
  {0.001, {"mm", "millimeters"}},
  {0.01, {"cm", "centimeters"}},
  {1609.344, {"mi", "miles"}},
  {1, {"m", "meters"}},
});

double ReadUnit(std::string_view name) {
  for (const auto& unit : kDistanceUnits) {
    if (!name.empty() && absl::c_linear_search(unit.names, name)) {
      return unit.meters;
    }
  }
  Fail(absl::StrCat("No distance unit match [", name, "]"));
}

double ReadMeters(std::string_view text, double unit) {
  if (text.empty()) {
    Fail("distance must not be null or empty");
  }
  auto number = text;
  [&] {
    for (const auto& candidate : kDistanceUnits) {
      for (const auto name : candidate.names) {
        if (!name.empty() && absl::ConsumeSuffix(&number, name)) {
          unit = candidate.meters;
          return;
        }
      }
    }
  }();
  double distance = 0;
  if (!absl::SimpleAtod(number, &distance)) {
    Fail(absl::StrCat("For input string: \"", number, "\""),
         "number_format_exception");
  }
  if (distance <= 0) {
    Fail("distance must be greater than zero");
  }
  if (!std::isfinite(distance * unit)) {
    Fail(absl::StrCat("radiusMeters: '", number, "' is invalid"),
         "query_shard_exception");
  }
  return distance * unit;
}

// A point outside of the earth is refused in any case.
void ReadValidation(JsonValue value) {
  const auto method = absl::AsciiStrToUpper(Text(value, "validation_method"));
  if (method != "STRICT" && method != "COERCE" &&
      method != "IGNORE_MALFORMED") {
    Fail(
      absl::StrCat("operator needs to be either [COERCE, IGNORE_MALFORMED, "
                   "STRICT], but not [",
                   method, "]"));
  }
}

void CheckPoint(connector::EsPoint point) {
  if (!connector::IsEsLatitude(point.lat) ||
      !connector::IsEsLongitude(point.lon)) {
    Fail("couldn't validate latitude/ longitude values",
         "query_shard_exception");
  }
}

connector::EsPoint ReadPoint(JsonValue value, std::string_view what) {
  const auto type = Type(value, what);
  const auto text = type == simdjson::ondemand::json_type::string
                      ? String(value, what)
                      : std::string{};
  const auto point =
    connector::ReadEsPoint(value, type, text, /*in_document=*/false);
  if (!point) {
    Fail(point.error(), "parse_exception");
  }
  return *point;
}

// Whether the distance is along the earth, not on a plane.
bool ReadsArc(JsonValue value) {
  const auto type = absl::AsciiStrToLower(Text(value, "distance_type"));
  if (type != "arc" && type != "plane") {
    Fail(absl::StrCat("No geo distance for [", type, "]"));
  }
  return type == "arc";
}

Clause GeoClause(const Scope& scope, std::string_view name,
                 bool ignore_unmapped, std::string_view query,
                 absl::FunctionRef<connector::EsCircleSql(const Field&)> sql) {
  const auto field = FindField(scope.fields, name);
  if (field.kind == FieldKind::Unmapped) {
    if (ignore_unmapped) {
      return {std::string{kMatchNone}};
    }
    Fail(absl::StrCat("failed to find geo field [", name, "]"),
         "query_shard_exception");
  }
  if (field.kind != FieldKind::Geo) {
    Fail(absl::StrCat("Field [", name, "] is of unsupported type [", field.type,
                      "] for [", query, "] query"),
         "query_shard_exception");
  }
  auto found = sql(field);
  std::vector<Clause> clauses;
  clauses.push_back(FieldClause(scope, field, std::move(found.ranges),
                                /*uses_match=*/false));
  if (!found.exact.empty()) {
    clauses.push_back({std::move(found.exact)});
  }
  return AllOf(scope, std::move(clauses));
}

Clause TranslateGeoDistance(JsonValue value, const Scope& scope) {
  constexpr std::string_view kWhat = "geo_distance";
  std::optional<std::string> distance;
  std::string name;
  connector::EsPoint center;
  double unit = 1;
  double boost = 1;
  bool ignore_unmapped = false;
  for (auto param : Object(value, kWhat)) {
    const auto key = std::string{Key(param)};
    auto given = Value(param);
    if (key == "distance") {
      if (Type(given, key) != simdjson::ondemand::json_type::null) {
        distance = Text(given, key);
      }
    } else if (key == "unit") {
      unit = ReadUnit(Text(given, key));
    } else if (key == "distance_type") {
      ReadsArc(given);
    } else if (key == "validation_method") {
      ReadValidation(given);
    } else if (key == "ignore_unmapped") {
      ignore_unmapped = Bool(given, key);
    } else if (key == "boost") {
      boost = ReadBoost(given, kWhat);
    } else if (key == "_name") {
      Fail("[geo_distance] parameter [_name] is not supported yet",
           "parsing_exception");
    } else if (!name.empty()) {
      Fail(absl::StrCat("failed to parse [geo_distance] query. unexpected "
                        "field [",
                        key, "]"),
           "parsing_exception");
    } else {
      name = key;
      center = ReadPoint(given, key);
    }
  }
  if (!distance) {
    Fail("geo_distance requires 'distance' to be specified",
         "parsing_exception");
  }
  const double meters = ReadMeters(*distance, unit);
  if (name.empty()) {
    Fail("fieldName must not be null or empty");
  }
  CheckPoint(center);
  return GeoClause(scope.Boosted(boost), name, ignore_unmapped, kWhat,
                   [&](const Field& field) {
                     return connector::EsDistanceSql(field.column, center,
                                                     meters);
                   });
}

struct GeoBox {
  std::optional<double> top;
  std::optional<double> left;
  std::optional<double> bottom;
  std::optional<double> right;
};

GeoBox ReadGeoBox(JsonValue value) {
  constexpr std::string_view kWhat = "geo_bounding_box";
  const auto fail = [](auto... reason) {
    Fail(absl::StrCat("failed to parse [geo_bounding_box] query. [", reason...,
                      "]"),
         "parse_exception");
  };
  GeoBox box;
  const auto set = [&](std::optional<double>& side, double degrees) {
    if (side) {
      fail("a side of the box that is given twice is not supported yet");
    }
    side = degrees;
  };
  for (auto param : Object(value, kWhat)) {
    const auto key = std::string{Key(param)};
    auto given = Value(param);
    if (key == "wkt") {
      const auto text = String(given, key);
      std::string_view sides = absl::StripAsciiWhitespace(text);
      constexpr std::string_view kShape = "bbox";
      const bool is_box = absl::StartsWithIgnoreCase(sides, kShape);
      if (is_box) {
        sides.remove_prefix(kShape.size());
        sides = absl::StripLeadingAsciiWhitespace(sides);
      }
      const auto numbers =
        is_box && absl::ConsumePrefix(&sides, "(") &&
            absl::ConsumeSuffix(&sides, ")")
          ? connector::ReadEsNumbers(absl::StrSplit(sides, ','))
          : std::vector<double>{};
      if (numbers.size() != 4) {
        fail("failed to parse WKT bounding box");
      }
      set(box.left, numbers[0]);
      set(box.right, numbers[1]);
      set(box.top, numbers[2]);
      set(box.bottom, numbers[3]);
      continue;
    }
    const bool top = key.starts_with("top");
    const bool left = key.ends_with("left");
    if (key == "top_left" || key == "top_right" || key == "bottom_left" ||
        key == "bottom_right") {
      const auto type = Type(given, key);
      const auto text = type == simdjson::ondemand::json_type::string
                          ? String(given, key)
                          : std::string{};
      const auto cell = connector::ReadEsGeohash(text);
      const auto point =
        cell ? connector::EsPoint{top ? cell->high.lat : cell->low.lat,
                                  left ? cell->low.lon : cell->high.lon}
             : [&] {
                 const auto read =
                   connector::ReadEsPoint(given, type, text, false);
                 if (!read) {
                   fail(read.error());
                 }
                 return *read;
               }();
      set(top ? box.top : box.bottom, point.lat);
      set(left ? box.left : box.right, point.lon);
    } else if (key == "top" || key == "left" || key == "bottom" ||
               key == "right") {
      double degrees = 0;
      if (!absl::SimpleAtod(Text(given, key), &degrees)) {
        fail("[", key, "] must be a number");
      }
      set(key == "top"      ? box.top
          : key == "left"   ? box.left
          : key == "bottom" ? box.bottom
                            : box.right,
          degrees);
    } else {
      fail("failed to parse bounding box. unexpected field [", key, "]");
    }
  }
  return box;
}

Clause TranslateGeoBox(JsonValue value, const Scope& scope) {
  constexpr std::string_view kWhat = "geo_bounding_box";
  std::optional<GeoBox> box;
  std::string name;
  double boost = 1;
  bool ignore_unmapped = false;
  for (auto param : Object(value, kWhat)) {
    const auto key = std::string{Key(param)};
    auto given = Value(param);
    if (key == "validation_method") {
      ReadValidation(given);
    } else if (key == "ignore_unmapped") {
      ignore_unmapped = Bool(given, key);
    } else if (key == "boost") {
      boost = ReadBoost(given, kWhat);
    } else if (box ||
               Type(given, key) != simdjson::ondemand::json_type::object) {
      Fail(absl::StrCat("failed to parse [geo_bounding_box] query. unexpected "
                        "field [",
                        key, "]"),
           "parsing_exception");
    } else {
      name = key;
      box = ReadGeoBox(given);
    }
  }
  if (!box) {
    Fail("failed to parse [geo_bounding_box] query. bounding box not provided",
         "parse_exception");
  }
  const auto side = [](const std::optional<double>& degrees,
                       std::string_view what) {
    if (!degrees || std::isnan(*degrees)) {
      Fail(absl::StrCat(what, " is invalid: NaN"));
    }
    return *degrees;
  };
  const double top = side(box->top, "top latitude");
  const double left = side(box->left, "left longitude");
  const double bottom = side(box->bottom, "bottom latitude");
  const double right = side(box->right, "right longitude");
  if (top < bottom) {
    Fail(
      absl::StrCat("top is below bottom corner: ", connector::EsDoubleText(top),
                   " vs. ", connector::EsDoubleText(bottom)));
  }
  const connector::EsPoint low{bottom, left};
  const connector::EsPoint high{top, right};
  CheckPoint(low);
  CheckPoint(high);
  return GeoClause(scope.Boosted(boost), name, ignore_unmapped, kWhat,
                   [&](const Field& field) -> connector::EsCircleSql {
                     return {connector::EsBoxSql(field.column, low, high)};
                   });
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

struct BoolClauses {
  std::vector<Clause> required;
  std::vector<Clause> should;
  bool requires_match = false;
  std::optional<std::string> min_match;
};

Scope NegatedScope(const Scope& scope) {
  auto out = scope;
  out.scoring = Scoring::None;
  out.negated = true;
  return out;
}

// clause comes from the negated scope.
Clause Negate(const Scope& scope, const Clause& clause) {
  Clause out{.uses_match = IsText(clause)};
  if (clause.sql == "TRUE" || clause.sql == kMatchNone) {
    out.sql = clause.sql == "TRUE" ? kMatchNone : "TRUE";
  } else {
    out.sql = absl::StrCat(
      "NOT (", out.uses_match ? clause.sql : ColumnSql(scope, clause), ")");
    MarkIndexed(out, clause.indexed);
  }
  if (scope.scoring != Scoring::None) {
    HideScore(out);
  }
  return out;
}

Clause BoolClause(const Scope& scope, BoolClauses clauses) {
  auto& [required, should, requires_match, min_match] = clauses;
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

Clause TranslateBool(JsonValue value, const Scope& outer) {
  BoolClauses clauses;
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
      clauses.requires_match |= !group.empty();
      if (hides) {
        absl::c_for_each(group, HideScore);
      }
      absl::c_move(group, std::back_inserter(clauses.required));
    } else if (key == "must_not") {
      for (const auto& clause :
           TranslateGroup(Value(entry), NegatedScope(scope), key)) {
        clauses.required.push_back(Negate(scope, clause));
      }
    } else if (key == "should") {
      absl::c_move(TranslateGroup(Value(entry), scope, key),
                   std::back_inserter(clauses.should));
    } else if (key == "minimum_should_match") {
      auto param = Value(entry);
      if (Type(param, key) != simdjson::ondemand::json_type::null) {
        clauses.min_match = Text(param, key);
      }
    } else {
      Fail(absl::StrCat("[bool] parameter [", key, "] is not supported yet"));
    }
  }
  return BoolClause(scope, std::move(clauses));
}

// query_string and simple_query_string.
class QueryStringClause {
 public:
  QueryStringClause(const Scope& scope, bool simple)
    : _scope{scope}, _simple{simple} {}

  Clause Translate(JsonValue value) {
    Read(value);
    CheckFields();
    const auto words =
      [&](LuceneQuery::Kind kind, const std::optional<std::string>& field,
          std::string_view text) { return Words(kind, field, text); };
    const auto query =
      _simple ? ParseSimpleQueryString(*_query, _flags, _conjunction, words)
              : ParseQueryString(*_query, _conjunction, words);
    if (!query) {
      return {std::string{kMatchNone}};
    }
    return Translate(*query, _scope.Boosted(_boost), _min_match);
  }

 private:
  using Kind = LuceneQuery::Kind;
  using Targets = std::vector<std::pair<Field, double>>;

  std::string_view Name() const {
    return _simple ? "simple_query_string" : "query_string";
  }

  void Read(JsonValue value) {
    for (auto param : Object(value, Name())) {
      const auto key = Key(param);
      auto body = Value(param);
      if (key == "query") {
        _query = Text(body, key);
      } else if (key == "fields") {
        ForEachElement(body, key, [&](JsonValue item) {
          _names.push_back(ReadMatchField(String(item, "fields")));
        });
      } else if (key == "default_operator") {
        _conjunction = IsConjunction(body);
      } else if (key == "minimum_should_match") {
        _min_match = Text(body, key);
      } else if (key == "lenient") {
        _lenient = Bool(body, key);
      } else if (key == "analyze_wildcard") {
        _analyzes_patterns = Bool(body, key);
      } else if (key == "boost") {
        _boost = ReadBoost(body, Name());
      } else if (key == "fuzzy_prefix_length" ||
                 key == "fuzzy_max_expansions") {
        _fuzzy.Read(absl::StripPrefix(key, "fuzzy_"), body);
      } else if (key == "fuzzy_transpositions") {
        _fuzzy.transpositions = Bool(body, key);
      } else if (_simple && key == "flags") {
        _flags = ReadFlags(body);
      } else if (_simple || !ReadQueryString(key, body)) {
        Fail(absl::StrCat("[", Name(), "] parameter [", key,
                          "] is not supported yet"),
             "parsing_exception");
      }
    }
    if (!_query) {
      Fail(absl::StrCat("[", Name(), "] must be provided with a [query]"),
           "parsing_exception");
    }
  }

  bool ReadQueryString(std::string_view key, JsonValue value) {
    if (key == "default_field") {
      _default_field = String(value, key);
    } else if (key == "type") {
      const auto type = String(value, key);
      if (type != "best_fields" && type != "most_fields") {
        Fail(absl::StrCat("[query_string] type [", type,
                          "] is not supported yet"));
      }
      _best = type == "best_fields";
    } else if (key == "fuzziness") {
      _fuzzy.fuzziness = ParseFuzziness(Text(value, key));
    } else if (key == "phrase_slop") {
      if (Int(value, key) != 0) {
        Fail("[query_string] supports phrases only without slop");
      }
    } else if (key == "allow_leading_wildcard") {
      _leading_wildcard = Bool(value, key);
    } else {
      return false;
    }
    return true;
  }

  static uint16_t ReadFlags(JsonValue value) {
    if (Type(value, "flags") == simdjson::ondemand::json_type::string) {
      return ParseSimpleQueryFlags(String(value, "flags"));
    }
    const auto flags = Int(value, "flags");
    return flags < 0 ? kSimpleAll : static_cast<uint16_t>(flags & kSimpleAll);
  }

  void CheckFields() {
    if (_default_field && !_names.empty()) {
      Fail(
        "[query_string] cannot use [fields] parameter in conjunction with "
        "[default_field]",
        "query_shard_exception");
    }
    if (_default_field == "*") {
      _default_field.reset();
    }
    if (!_default_field &&
        (_names.empty() || absl::c_any_of(_names, [](const auto& name) {
           return name.name == "*";
         }))) {
      _lenient = _lenient.value_or(true);
    }
  }

  // The fields of the words that don't name one.
  Targets DefaultTargets() const {
    if (_default_field || _names.empty()) {
      return Resolve(_default_field ? std::string_view{*_default_field} : "*",
                     1);
    }
    Targets out;
    for (const auto& [name, boost] : _names) {
      for (auto& target : Resolve(name, boost)) {
        const auto it = absl::c_find_if(out, [&](const auto& other) {
          return other.first.name == target.first.name;
        });
        if (it == out.end()) {
          out.push_back(std::move(target));
        } else {
          it->second *= target.second;
        }
      }
    }
    return out;
  }

  // The mapped fields a name or a pattern stands for.
  Targets Resolve(std::string_view name, double boost) const {
    Targets out;
    if (!absl::StrContains(name, '*')) {
      auto field = FindField(_scope.fields, name);
      if (field.kind != FieldKind::Unmapped) {
        out.emplace_back(std::move(field), boost);
      } else if (name.starts_with('_') && name != "_exists_") {
        Fail(
          absl::StrCat("[", Name(), "] on [", name, "] is not supported yet"));
      }
      return out;
    }
    RefuseReached(_scope.fields, name);
    for (const auto& [mapped, type] : _scope.fields) {
      if (type.type != connector::kEsDisabledType && mapped != "_id" &&
          type.type != "binary" && type.type != "geo_point" &&
          type.type != connector::kEsVectorType &&
          (name != "*" || type.target.empty()) &&
          MatchesWildcard(mapped, name)) {
        out.emplace_back(FindField(_scope.fields, mapped), boost);
      }
    }
    absl::c_sort(out, [](const auto& lhs, const auto& rhs) {
      return lhs.first.name < rhs.first.name;
    });
    return out;
  }

  Targets TargetsOf(const std::optional<std::string>& field) const {
    if (field) {
      return Resolve(*field, 1);
    }
    if (!_targets) {
      _targets = DefaultTargets();
    }
    return *_targets;
  }

  std::vector<std::string> Words(Kind kind,
                                 const std::optional<std::string>& name,
                                 std::string_view text) const {
    if (kind == Kind::Text && !CompareText(name, text).empty()) {
      return {std::string{text}};
    }
    const auto targets = TargetsOf(name);
    if (_simple && kind == Kind::Prefix && targets.empty()) {
      return {};
    }
    if (kind == Kind::Prefix && !_analyzes_patterns) {
      return {std::string{text}};
    }
    if (targets.empty() || absl::c_any_of(targets, [](const auto& target) {
          return target.first.kind != FieldKind::Text;
        })) {
      return {std::string{text}};
    }
    auto words = Analyze(_scope, targets.front().first, text);
    if (words.empty() || (kind == Kind::Text && targets.size() == 1)) {
      return words;
    }
    return {std::string{text}};
  }

  // The operator of a text such as ">=5", which one named field compares with.
  std::string_view CompareText(const std::optional<std::string>& field,
                               std::string_view text) const {
    if (_simple || (!field && !_default_field) || text.size() < 2 ||
        (text[0] != '>' && text[0] != '<')) {
      return "";
    }
    return text.substr(0, text[1] == '=' && text.size() > 2 ? 2 : 1);
  }

  Clause Translate(const LuceneQuery& query, const Scope& outer,
                   std::optional<std::string> min_match) const {
    const auto scope = outer.Boosted(query.boost);
    if (query.kind == Kind::MatchAll) {
      return ColumnClause(scope, "TRUE");
    }
    if (query.kind != Kind::Bool) {
      return Leaf(query, scope);
    }
    BoolClauses clauses{.min_match = std::move(min_match)};
    for (const auto& [occur, clause] : query.clauses) {
      switch (occur) {
        case LuceneQuery::Occur::Must:
          clauses.requires_match = true;
          clauses.required.push_back(Translate(clause, scope, std::nullopt));
          break;
        case LuceneQuery::Occur::Should:
          clauses.should.push_back(Translate(clause, scope, std::nullopt));
          break;
        case LuceneQuery::Occur::MustNot:
          clauses.required.push_back(Negate(
            scope, Translate(clause, NegatedScope(scope), std::nullopt)));
          break;
      }
    }
    return BoolClause(scope, std::move(clauses));
  }

  Clause Leaf(const LuceneQuery& query, const Scope& scope) const {
    if (query.field == "_exists_" &&
        (query.kind == Kind::Text || query.kind == Kind::Phrase)) {
      return absl::StrContains(query.text, '*')
               ? Clause{std::string{kMatchNone}}
               : ExistsClause(scope, query.text);
    }
    if (query.kind == Kind::Text) {
      if (const auto op = CompareText(query.field, query.text); !op.empty()) {
        LuceneQuery range{.kind = Kind::Range, .field = query.field};
        const bool above = op.front() == '>';
        (above ? range.low : range.high) = query.text.substr(op.size());
        (above ? range.includes_low : range.includes_high) = op.size() == 2;
        return Leaf(range, scope);
      }
    }
    if (query.kind == Kind::Wildcard && !_leading_wildcard &&
        query.text != "*") {
      if (query.text.starts_with('*') || query.text.starts_with('?')) {
        Fail(absl::StrCat("Failed to parse query [", *_query,
                          "]: a term cannot start with a wildcard"),
             "query_shard_exception");
      }
    }
    std::vector<Clause> options;
    for (const auto& [field, boost] : TargetsOf(query.field)) {
      options.push_back(OnField(query, scope.Boosted(boost), field));
    }
    return AnyOf(scope, std::move(options), 1,
                 _best && (!_simple || query.kind == Kind::Phrase));
  }

  Clause OnField(const LuceneQuery& query, const Scope& scope,
                 const Field& field) const {
    const bool text = field.kind == FieldKind::Text;
    switch (query.kind) {
      case Kind::Text:
        if (text) {
          return TextClause(scope, field, query.text,
                            _conjunction ? TextMatch::All : TextMatch::Any);
        }
        return Accepts(field, query.text)
                 ? EqualityClause(scope, field, TextOperand(query.text, field))
                 : Clause{std::string{kMatchNone}};
      case Kind::Phrase:
        if (query.slop != 0 && text &&
            Analyze(scope, field, query.text).size() > 1) {
          Fail(
            absl::StrCat("[", Name(), "] supports phrases only without slop"));
        }
        if (text) {
          return TextClause(scope, field, query.text, TextMatch::Phrase);
        }
        return Accepts(field, query.text)
                 ? EqualityClause(scope, field, TextOperand(query.text, field))
                 : Clause{std::string{kMatchNone}};
      case Kind::Prefix:
        // The terms of a boolean field are T and F.
        if (field.kind == FieldKind::Boolean && _simple && _analyzes_patterns &&
            (query.text == "T" || query.text == "F")) {
          return FieldClause(
            scope, field,
            absl::StrCat(field.sql, query.text == "T" ? " = TRUE" : " = FALSE"),
            /*uses_match=*/false);
        }
        return HasTerms(field, "prefix", "keyword, text and wildcard")
                 ? PrefixClause(scope, field, query.text)
                 : Clause{std::string{kMatchNone}};
      case Kind::Wildcard:
        if (query.text == "*") {
          return ExistsClause(scope, field.name);
        }
        return HasTerms(field, "wildcard", "keyword, text and wildcard")
                 ? LikeClause(scope, field,
                              NormalizedTerm(scope, field, query.text),
                              /*wildcard=*/true)
                 : Clause{std::string{kMatchNone}};
      case Kind::Regexp:
        return HasTerms(field, "regexp", "keyword and text")
                 ? RegexpClause(scope, field,
                                RegexpToRe2(query.text, kRegexpAll,
                                            /*any_case=*/false))
                 : Clause{std::string{kMatchNone}};
      case Kind::Fuzzy: {
        auto options = _fuzzy;
        if (!query.fuzziness.empty()) {
          options.fuzziness = ReadEdits(query.fuzziness);
        }
        return HasTerms(field, "fuzzy", "keyword and text")
                 ? FuzzyClause(scope, field,
                               NormalizedTerm(scope, field, query.text),
                               options)
                 : Clause{std::string{kMatchNone}};
      }
      case Kind::Range:
        return RangeOf(query, scope, field);
      case Kind::MatchAll:
      case Kind::Bool:
        break;
    }
    SDB_UNREACHABLE();
  }

  static Fuzziness ReadEdits(std::string_view text) {
    if (double edits = 0;
        absl::SimpleAtod(text, &edits) && edits != std::trunc(edits)) {
      Fail(absl::StrCat("fuzziness needs to be one of 0.0, 1.0 or 2.0 but was ",
                        text),
           "query_shard_exception");
    }
    return ParseFuzziness(text);
  }

  Clause PrefixClause(const Scope& scope, const Field& field,
                      std::string_view text) const {
    if (field.kind != FieldKind::Text || !_analyzes_patterns) {
      return LikeClause(scope, field, NormalizedTerm(scope, field, text),
                        /*wildcard=*/false);
    }
    auto words = Analyze(scope, field, text);
    if (words.empty()) {
      return {std::string{kMatchNone}};
    }
    const auto prefix = std::move(words.back());
    words.pop_back();
    std::vector<Clause> clauses;
    for (const auto& word : words) {
      clauses.push_back(TextClause(scope, field, word, TextMatch::Any));
    }
    clauses.push_back(LikeClause(scope, field, prefix, /*wildcard=*/false));
    return _conjunction ? AllOf(scope, std::move(clauses))
                        : AnyOf(scope, std::move(clauses), 1, /*best=*/false);
  }

  Clause RangeOf(const LuceneQuery& query, const Scope& scope,
                 const Field& field) const {
    if (!query.low && !query.high) {
      return field.kind == FieldKind::Text
               ? LikeClause(scope, field, "*", /*wildcard=*/true)
               : ExistsClause(scope, field.name);
    }
    const auto bound = [&](const std::optional<std::string>& text,
                           bool inclusive) -> std::optional<Bound> {
      if (!text) {
        return std::nullopt;
      }
      if (field.kind == FieldKind::Text) {
        return Bound{{.text = NormalizedTerm(scope, field, *text)}, inclusive};
      }
      return Bound{{.operand = TextOperand(*text, field)}, inclusive};
    };
    if ((query.low && !Accepts(field, *query.low)) ||
        (query.high && !Accepts(field, *query.high))) {
      return {std::string{kMatchNone}};
    }
    return RangeClause(scope, field, bound(query.low, query.includes_low),
                       bound(query.high, query.includes_high));
  }

  static bool IsDateMath(const Field& field, std::string_view text) {
    if (const auto split = text.find("||"); split != std::string_view::npos) {
      return ReadDate(text.substr(0, split), field).has_value();
    }
    return absl::ConsumePrefix(&text, "now") &&
           (text.empty() || absl::StrContains("+-/", text.front()));
  }

  // Whether the field can hold the text. If not, an error unless lenient.
  bool Accepts(const Field& field, std::string_view text) const {
    switch (field.kind) {
      case FieldKind::Number: {
        const auto number = absl::StripAsciiWhitespace(text);
        if (duckdb::TextParse::DecimalSyntax(number.data(), number.size(),
                                             '.')) {
          return true;
        }
        break;
      }
      case FieldKind::Boolean:
        if (text == "true" || text == "false" || text.empty()) {
          return true;
        }
        break;
      case FieldKind::Ip:
        return !Lenient() || ReadIpRange(text).has_value();
      case FieldKind::Geo:
      case FieldKind::Vector:
        return !Lenient();
      case FieldKind::Binary:
        return _simple && !Lenient();
      case FieldKind::Date:
        if (IsNanos(field)) {
          const auto date = ParseFormat(field.format).ReadNanos(text);
          if (date &&
              (!Lenient() || (connector::EsNanosProblem(date->first).empty() &&
                              connector::EsNanosProblem(date->last).empty()))) {
            return true;
          }
        } else if (ReadDate(text, field)) {
          return true;
        }
        if (IsDateMath(field, text)) {
          Fail(absl::StrCat("date math [", text, "] is not supported yet"));
        }
        break;
      default:
        return true;
    }
    if (!Lenient()) {
      Fail(absl::StrCat("failed to create query: For input string: \"", text,
                        "\""),
           "query_shard_exception");
    }
    return false;
  }

  bool HasTerms(const Field& field, std::string_view what,
                std::string_view kinds) const {
    if (field.kind == FieldKind::Text ||
        (field.kind == FieldKind::Keyword && field.name != "_id")) {
      return true;
    }
    if (!Lenient()) {
      RequireTerms(_scope, field, what, kinds);
    }
    return false;
  }

  bool Lenient() const { return _lenient.value_or(false); }

  Scope _scope;
  bool _simple;
  std::optional<std::string> _query;
  std::vector<MatchField> _names;
  std::optional<std::string> _default_field;
  mutable std::optional<Targets> _targets;
  std::optional<std::string> _min_match;
  std::optional<bool> _lenient;
  uint16_t _flags = kSimpleAll;
  FuzzyOptions _fuzzy;
  double _boost = 1;
  bool _conjunction = false;
  bool _analyzes_patterns = false;
  bool _leading_wildcard = true;
  bool _best = true;
};

// What Elasticsearch has and this API doesn't: other names are errors there
// too.
constexpr std::string_view kOtherQueries[] = {
  "boosting",
  "combined_fields",
  "dis_max",
  "distance_feature",
  "function_score",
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
  "rank_feature",
  "rule",
  "script",
  "script_score",
  "semantic",
  "shape",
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
    } else if (key == "geo_bounding_box") {
      out = TranslateGeoBox(Value(entry), scope);
    } else if (key == "geo_distance") {
      out = TranslateGeoDistance(Value(entry), scope);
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
    } else if (key == "query_string" || key == "simple_query_string") {
      out = QueryStringClause{scope, key == "simple_query_string"}.Translate(
        Value(entry));
    } else if (key == "constant_score") {
      out = TranslateConstantScore(Value(entry), scope);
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
  if (field.type == "match_only_text") {
    Fail("match_only_text fields do not support sorting and aggregations");
  }
  if (field.kind == FieldKind::Binary) {
    Fail(absl::StrCat("Can't load fielddata on [", name,
                      "] because fielddata is unsupported on fields of type "
                      "[binary]. Use doc values instead."));
  }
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
    auto field = SortableField(fields, name);
    if (field.kind == FieldKind::Vector) {
      Fail(absl::StrCat("Field [", name, "] of type [", field.type,
                        "] doesn't support sort"));
    }
    if (field.kind == FieldKind::Geo) {
      Fail(
        "can't sort on geo_point or point field without using specific "
        "sorting feature, like geo_distance");
    }
    return field;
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
  if (field.kind == FieldKind::Keyword || field.kind == FieldKind::Ip ||
      field.kind == FieldKind::Unmapped) {
    return "null";
  }
  if (IsNanos(field) && descending) {
    return "0";
  }
  if (field.type == "unsigned_long") {
    return descending ? "0" : "18446744073709551615";
  }
  if (IsWhole(field) && field.type != "long") {
    return descending ? "-2147483648" : "2147483647";
  }
  if (field.type == "double" || field.type == "float" ||
      field.type == "half_float" || field.type == "scaled_float") {
    return descending ? R"("-Infinity")" : R"("Infinity")";
  }
  return descending ? "-9223372036854775808" : "9223372036854775807";
}

// The values that Elasticsearch sorts, aggregates and returns: a scaled_float
// is its whole number times 1 / factor there, which rounds.
std::string ValueSql(const Field& field) {
  if (field.kind == FieldKind::Ip) {
    return absl::StrCat(connector::kEsIpKeyFunction, "(", field.sql, ")");
  }
  if (field.kind == FieldKind::Vector) {
    return absl::StrCat(connector::kEsVectorTextFunction, "(", field.column,
                        ", FALSE)");
  }
  if (field.kind == FieldKind::Geo) {
    return absl::StrCat(connector::kEsGeoTextFunction, "(", field.sql, ", ",
                        connector::EsLongitudeSql(field.column), ")");
  }
  return field.factor == 0
           ? field.sql
           : absl::StrCat("(round(", field.sql, " * ", DoubleSql(field.factor),
                          ") * ", DoubleSql(1 / field.factor), ")");
}

void AddSort(std::string_view name, std::string_view order,
             const FieldTypes& fields, SearchRequest& out,
             std::string_view format = {}) {
  if (order != "asc" && order != "desc") {
    Fail(absl::StrCat("unknown sort order [", order, "]"));
  }
  const bool descending = order == "desc";
  auto field = SortedField(fields, name);
  if (!format.empty() && field.kind != FieldKind::Date &&
      field.kind != FieldKind::Unmapped) {
    Fail(absl::StrCat("Field [", name, "] of type [", field.type,
                      "] does not support custom formats"));
  }
  // Dates sort by the millisecond, as Elasticsearch keeps them: two dates in
  // one millisecond leave the order to the next field.
  if (!out.sort_fields.empty()) {
    auto& previous = out.sort_fields.back();
    previous.by_millisecond = FindField(fields, previous.name).type == "date";
  }
  const auto missing = MissingValue(field, descending);
  // Documents can have the value that stands for a missing one.
  if (field.type == "unsigned_long") {
    field.sql = absl::StrCat("coalesce(", field.sql, ", ", missing, ")");
  } else if (IsNanos(field) && descending) {
    field.sql = absl::StrCat("coalesce(", field.sql, ", ", NanosSql(0), ")");
  }
  auto shown = field.kind == FieldKind::Boolean
                 ? absl::StrCat(field.sql, "::INTEGER")
                 : ValueSql(field);
  out.sort_fields.push_back({
    .name = std::string{name},
    .column = field.kind == FieldKind::Ip ? shown : field.sql,
    .shown = std::move(shown),
    .missing = missing,
    .is_score = name == "_score",
    .descending = descending,
    .nanos = IsNanos(field),
    .format =
      format.empty() ? std::nullopt : std::optional{ParseFormat(format)},
  });
}

std::string_view DefaultOrder(std::string_view field) {
  return field == "_score" ? "desc" : "asc";
}

constexpr std::string_view kGeoSort = "_geo_distance";
constexpr std::string_view kInfiniteDistance = "'Infinity'::DOUBLE";

void AddGeoSort(JsonValue value, const FieldTypes& fields, SearchRequest& out) {
  std::string name;
  connector::EsPoint center;
  std::string order = "asc";
  double unit = 1;
  bool arc = true;
  for (auto param : Object(value, kGeoSort)) {
    const auto key = std::string{Key(param)};
    auto given = Value(param);
    if (key == "order") {
      order = absl::AsciiStrToLower(String(given, key));
    } else if (key == "unit") {
      unit = ReadUnit(Text(given, key));
    } else if (key == "distance_type") {
      arc = ReadsArc(given);
    } else if (key == "validation_method") {
      ReadValidation(given);
    } else if (key == "mode") {
      const auto mode = absl::AsciiStrToLower(Text(given, key));
      if (mode == "sum") {
        Fail("sort_mode [sum] isn't supported for sorting by geo distance");
      }
      if (mode != "min" && mode != "max" && mode != "avg" && mode != "median") {
        Fail(absl::StrCat("Unknown SortMode [", mode, "]"));
      }
    } else if (key == "ignore_unmapped") {
      if (Bool(given, key)) {
        Fail(
          "[_geo_distance] parameter [ignore_unmapped] is not supported yet");
      }
    } else if (!name.empty()) {
      Fail(absl::StrCat("Trying to reset fieldName to [", key,
                        "], already set to [", name, "]."),
           "parsing_exception");
    } else {
      name = key;
      center = ReadPoint(given, key);
    }
  }
  if (name.empty()) {
    Fail("Geo distance sorting needs at least one point.");
  }
  if (order != "asc" && order != "desc") {
    Fail(absl::StrCat("unknown sort order [", order, "]"));
  }
  // Elasticsearch measures along the earth for a plain distance in meters.
  if (!arc && unit != 1) {
    Fail("[_geo_distance] with [distance_type] [plane] is not supported yet");
  }
  CheckPoint(center);
  const auto field = FindField(fields, name);
  if (field.kind == FieldKind::Unmapped) {
    Fail(absl::StrCat("failed to find mapper for [", name,
                      "] for geo distance based sort"));
  }
  if (field.kind != FieldKind::Geo) {
    Fail(absl::StrCat("unable to apply geo distance sort to field [", name,
                      "] of type [", field.type, "]"));
  }
  if (!out.sort_fields.empty()) {
    auto& previous = out.sort_fields.back();
    previous.by_millisecond = FindField(fields, previous.name).type == "date";
  }
  auto sql =
    absl::StrCat("coalesce(", connector::kEsGeoMetersFunction, "(", field.sql,
                 ", ", connector::EsLongitudeSql(field.column), ", ",
                 DoubleSql(center.lat), ", ", DoubleSql(center.lon), ")", " / ",
                 DoubleSql(unit), ", ", kInfiniteDistance, ")");
  out.sort_fields.push_back({
    .name = std::move(name),
    .column = sql,
    .shown = std::move(sql),
    .descending = order == "desc",
    .is_distance = true,
  });
}

Operand DistanceCursor(JsonValue value, const SortField& key, size_t position) {
  if (Type(value, "search_after") == simdjson::ondemand::json_type::null) {
    Fail(absl::StrCat("[search_after] value at position ", position,
                      " cannot be null for sort field [", key.name, "]"));
  }
  double distance = 0;
  if (!absl::SimpleAtod(Text(value, "search_after"), &distance) ||
      std::isnan(distance) || distance < 0) {
    Fail(absl::StrCat("Failed to parse search_after value for field [",
                      key.name, "]."));
  }
  return ExactOperand(std::isinf(distance) ? std::string{kInfiniteDistance}
                                           : DoubleSql(distance));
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
      if (name == kGeoSort) {
        AddGeoSort(body, fields, out);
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

// The scaled_floats next to a value that a search returned, see ValueSql.
Operand ShownOperand(double value, const Field& field) {
  auto last =
    static_cast<double>(connector::ScaleEsNumber(value, field.factor));
  auto first = last;
  const auto shown = last * (1 / field.factor);
  last -= shown > value;
  first += shown < value;
  return {DoubleSql(first / field.factor), DoubleSql(last / field.factor)};
}

// The value of a cursor as SQL; nullopt = the document has no value.
std::optional<Operand> ReadCursor(JsonValue value, const Field& field,
                                  const SortField& key, size_t position) {
  constexpr std::string_view kWhat = "search_after";
  const auto type = Type(value, kWhat);
  if (type == simdjson::ondemand::json_type::null) {
    if (field.kind != FieldKind::Keyword && field.kind != FieldKind::Ip) {
      Fail(absl::StrCat("[search_after] value at position ", position,
                        " cannot be null for sort field [", field.name, "]"));
    }
    return std::nullopt;
  }
  const auto text = Text(value, kWhat);
  const auto missing = key.missing;
  if (field.kind == FieldKind::Keyword) {
    return TextOperand(text, field);
  }
  if (field.kind == FieldKind::Ip) {
    auto address = TextOperand(text, field);
    RequireValue(address);
    return address;
  }
  const auto parse_error = [&] {
    Fail(absl::StrCat("Failed to parse search_after value for field [",
                      field.name, "]."));
  };
  if (field.type == "unsigned_long") {
    if (uint64_t whole = 0; !absl::c_all_of(text, absl::ascii_isdigit) ||
                            !absl::SimpleAtoi(text, &whole)) {
      parse_error();
    }
    return ExactOperand(text);
  }
  if (IsNanos(field) && (key.descending || text != missing)) {
    if (type == simdjson::ondemand::json_type::number) {
      int64_t nanos = 0;
      if (!absl::SimpleAtoi(text, &nanos) ||
          nanos == std::numeric_limits<int64_t>::max()) {
        parse_error();
      }
      return ExactOperand(NanosSql(nanos));
    }
    const auto date =
      (key.format ? *key.format : ParseFormat(field.format)).ReadNanos(text);
    if (!date) {
      parse_error();
    }
    return ExactOperand(NanosOperand(text, {date->first, date->first}).first);
  }
  if (text == absl::StripSuffix(absl::StripPrefix(missing, "\""), "\"")) {
    return std::nullopt;
  }
  if (field.kind == FieldKind::Date) {
    const auto date = type == simdjson::ondemand::json_type::number
                        ? ReadDate(text, InFormat(field, kEpochMillis))
                      : key.format ? key.format->ReadQuery(text)
                                   : ReadDate(text, field);
    if (!date) {
      parse_error();
    }
    // Dates sort by the millisecond.
    return Operand{DateLiteral(date->first),
                   DateLiteral(duckdb::timestamp_t{date->first.value + 999})};
  }
  if (int64_t whole = 0;
      IsWhole(field) &&
      (text.find_first_not_of("-0123456789") != std::string::npos ||
       !absl::SimpleAtoi(text, &whole))) {
    parse_error();
  }
  if (field.factor != 0) {
    double at = 0;
    if (!absl::SimpleAtod(text, &at)) {
      parse_error();
    }
    return ShownOperand(at, field);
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
      if (keys[count].is_distance) {
        cursor.push_back(DistanceCursor(item, keys[count], count));
        ++count;
        return;
      }
      const auto field = SortedField(fields, keys[count].name);
      if (field.kind == FieldKind::Unmapped) {
        Fail(absl::StrCat("No mapping found for [", field.name,
                          "] in order to sort on"),
             "query_shard_exception");
      }
      cursor.push_back(ReadCursor(item, field, keys[count], count));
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
                                          const Scope& scope) {
  auto clause = TranslateQuery(value, scope);
  return {std::string{key}, {std::move(clause.sql), clause.uses_match}};
}

void ReadAggregationFilters(JsonValue value, const Scope& scope,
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
          ReadAggregationFilter(Key(filter), Value(filter), scope));
      }
      absl::c_stable_sort(agg.filters, [](const auto& lhs, const auto& rhs) {
        return lhs.key < rhs.key;
      });
    } else if (key == "filters" &&
               type == simdjson::ondemand::json_type::array) {
      agg.buckets = Aggregation::Buckets::kAnonymous;
      ForEachElement(param, key, [&](JsonValue filter) {
        agg.filters.push_back(ReadAggregationFilter({}, filter, scope));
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

// scope is for its filters, which don't score.
Aggregation TranslateAggregation(std::string_view name, JsonValue value,
                                 const Scope& scope) {
  const auto& fields = scope.fields;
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
      agg.filters.push_back(ReadAggregationFilter({}, filter, scope));
      continue;
    } else if (key == "filters") {
      agg.kind = Aggregation::Kind::kFilters;
      ReadAggregationFilters(Value(entry), scope, agg);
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
          agg.format = field.format;
          const bool takes_unmapped =
            counts_missing || agg.kind == Aggregation::Kind::kStats;
          return takes_unmapped && field.kind == FieldKind::Unmapped
                   ? "NULL::DOUBLE"
                 // Elasticsearch aggregates them by the millisecond.
                 : IsNanos(field) ? absl::StrCat("make_timestamp_ms(epoch_ns(",
                                                 field.sql, ") // 1000000)")
                                  : ValueSql(field);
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
  if (const auto field = FindField(fields, agg.field);
      field.kind == FieldKind::Vector ||
      ((field.kind == FieldKind::Keyword || field.kind == FieldKind::Ip ||
        field.kind == FieldKind::Geo) &&
       (agg.kind != Aggregation::Kind::kTerms ||
        field.kind == FieldKind::Geo) &&
       agg.kind != Aggregation::Kind::kValueCount &&
       agg.kind != Aggregation::Kind::kMissing &&
       agg.kind != Aggregation::Kind::kCardinality)) {
    Fail(absl::StrCat("Field [", agg.field, "] of type [", field.type,
                      "] is not supported for aggregation [", agg.type, "]"));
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

// The column has the point rounded.
std::string PointInSourceSql(const Field& field, std::string_view format,
                             const FieldTypes& fields) {
  const auto& target = fields.find(field.name)->second.target;
  return absl::StrCat(connector::kEsGeoSourceFunction, "(",
                      SqlIdentifier("_source"), ", ",
                      SqlLiteral(target.empty() ? field.name : target), ", ",
                      SqlLiteral(format), ")");
}

void AddHitField(const Field& field, std::string_view format, bool doc_value,
                 const FieldTypes& fields, SearchRequest& out) {
  HitField added{
    .name = std::string{field.name},
    .sql =
      doc_value || field.kind == FieldKind::Ip ? ValueSql(field) : field.sql,
    .ignoring = doc_value || field.ignore_above.empty()
                  ? std::string{}
                  : fields.find(field.name)->second.column,
    .type = field.type,
    .doc_value = doc_value,
  };
  if (field.kind == FieldKind::Vector) {
    if (!format.empty()) {
      Fail(absl::StrCat("Field [", field.name, "] of type [", field.type,
                        "] doesn't support formats."));
    }
    if (!doc_value) {
      added.sql = absl::StrCat(connector::kEsVectorTextFunction, "(",
                               field.column, ", TRUE)");
    }
  } else if (field.kind == FieldKind::Geo && !doc_value) {
    if (!format.empty() && format != connector::kEsGeoJson &&
        format != connector::kEsWkt) {
      Fail(absl::StrCat("error fetching [", field.name,
                        "]: Unrecognized geometry format [", format, "]."));
    }
    added.sql = PointInSourceSql(
      field, format.empty() ? connector::kEsGeoJson : format, fields);
  } else if (field.kind == FieldKind::Date) {
    added.format = ParseFormat(format.empty() ? field.format : format);
  } else if (!format.empty() && field.kind == FieldKind::Number) {
    Fail("the format of a number is not supported yet");
  } else if (!format.empty()) {
    Fail(absl::StrCat("Field [", field.name, "] of type [", field.type,
                      "] doesn't support formats."));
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
  RefuseReached(fields, name);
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

void ApplyStoredFields(const FieldTypes& fields, SearchRequest& out) {
  const auto& names = *out.stored_fields;
  if (!absl::c_linear_search(names, "_none_")) {
    for (const auto& [name, type] : fields) {
      if (!type.store ||
          absl::c_any_of(
            out.hit_fields,
            [&](const HitField& field) { return field.name == name; }) ||
          absl::c_none_of(names, [&](const std::string& pattern) {
            return MatchesWildcard(name, pattern);
          })) {
        continue;
      }
      const auto field = FindField(fields, name);
      AddHitField(field, {}, false, fields, out);
      auto& added = out.hit_fields.back();
      added.ignoring.clear();
      if (field.kind == FieldKind::Geo) {
        added.sql = PointInSourceSql(field, {}, fields);
      }
    }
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

float ReadMinScore(std::string_view text) {
  float bound = 0;
  if (!absl::SimpleAtof(text, &bound) || !std::isfinite(bound)) {
    Fail(absl::StrCat(
      "Failed to parse float parameter [min_score] with value [", text, "]"));
  }
  return bound;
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

struct CountedTerm {
  int64_t docs = 0;
  double rarity = 0;
};

using CountedTerms = irs::containers::FlatHashMap<size_t, CountedTerm>;

// Writes the rarity of the terms into the score and, for min_score, the query.
// Elasticsearch computes it from the number of documents with the term. nullopt
// = they are yet to be counted.
std::optional<CountedTerms> CountTerms(const Score& score, std::string& where,
                                       SearchRequest& out) {
  CountedTerms counted;
  const auto& terms = out.lookups.terms;
  std::vector<std::string> columns;
  const auto column = [&](std::string sql) -> size_t {
    const auto it = absl::c_find(columns, sql);
    const auto at = it - columns.begin();
    if (it == columns.end()) {
      columns.push_back(std::move(sql));
    }
    return at;
  };
  struct Used {
    size_t term;
    size_t all;
    size_t docs;
  };
  std::vector<Used> used;
  for (size_t term = 0; term < terms.size(); ++term) {
    if (absl::StrContains(out.score_sql, RarityMark(term))) {
      used.push_back({term,
                      column(absl::StrCat("count(", terms[term].column, ")")),
                      column(absl::StrCat("count_if(", terms[term].sql, ")"))});
    }
  }
  if (used.empty()) {
    return counted;
  }
  // The documents of exclusive terms add up to the total.
  const bool whole = !score.any.empty() && where == score.any;
  std::optional<size_t> total;
  if (whole && !score.exclusive) {
    total = column(absl::StrCat("count_if(", where, ")"));
  }
  const auto* const rows = Lookup(
    out.lookups, absl::StrCat("SELECT ", absl::StrJoin(columns, ", "),
                              " FROM \"es\".", SqlIdentifier(out.index)));
  if (rows == nullptr) {
    return std::nullopt;
  }
  const auto count = [&](size_t at) {
    int64_t docs = 0;
    std::ignore = absl::SimpleAtoi(rows->front()[at], &docs);
    return docs;
  };
  int64_t sum = 0;
  for (const auto& [term, all, matching] : used) {
    if (where == absl::StrCat("(", terms[term].sql, ")")) {
      total = matching;
    }
    const auto docs = count(matching);
    const auto others = count(all) - docs;
    const auto rarity = std::log(1 + (static_cast<double>(others) + 0.5) /
                                       (static_cast<double>(docs) + 0.5));
    // With an exponent it is a double, not a decimal.
    const std::pair<std::string, std::string> value{
      RarityMark(term), absl::StrFormat("%.17e", rarity)};
    absl::StrReplaceAll({value}, &out.score_sql);
    absl::StrReplaceAll({value}, &where);
    counted.emplace(term, CountedTerm{docs, rarity});
    sum += docs;
  }
  if (total) {
    out.total = count(*total);
  } else if (whole) {
    out.total = sum;
  }
  return counted;
}

// Splits the hits by the options they match. Reading them group by group takes
// no sort, and the first group mostly fills the page.
void GroupByScore(const Score& score, const CountedTerms& counted,
                  std::string_view where, SearchRequest& out) {
  static constexpr size_t kMaxGroups = 16;
  // One statement sorts so few hits faster than several find them.
  static constexpr int64_t kFewHits = 100;
  const auto sum = [&](double constant, std::span<const Rarity> rarity) {
    for (const auto& [boost, term] : rarity) {
      constant += boost * counted.at(term).rarity;
    }
    return constant;
  };
  const auto same = sum(score.constant, score.rarity);
  auto& groups = out.score_groups;
  const auto add = [&](std::string_view condition, double own) {
    const auto it = absl::c_find_if(groups, [&](const ScoreGroup& group) {
      return static_cast<float>(group.score) == static_cast<float>(same + own);
    });
    if (it == groups.end()) {
      groups.emplace_back(std::string{condition}, same + own);
    } else {
      absl::StrAppend(&it->where, " OR ", condition);
    }
  };
  const auto misses = [](const Option& option) {
    return absl::StrCat("(", option.sql, ") IS NOT TRUE");
  };
  std::vector<const Option*> options;
  std::vector<double> scores;
  for (const auto& option : score.options) {
    if (absl::c_all_of(option.rarity, [&](const Rarity& rarity) {
          return counted.at(rarity.term).docs > 0;
        })) {
      options.push_back(&option);
      scores.push_back(sum(option.constant, option.rarity));
    }
  }
  const bool exclusive = score.exclusive || options.size() == 1;
  const bool whole = exclusive && !score.any.empty() && where == score.any;
  if (options.empty() || options.size() > (whole ? kMaxGroups : 2) ||
      ReadsTwice(where)) {
    return;
  }
  std::vector<std::string> none;
  for (size_t i = 0; i < options.size(); ++i) {
    const auto& option = *options[i];
    const auto& other = *options[options.size() - 1 - i];
    add(exclusive
          ? absl::StrCat("(", option.sql, ")")
          : absl::StrCat("((", option.sql, ") AND ", misses(other), ")"),
        scores[i]);
    none.push_back(misses(option));
  }
  if (!exclusive) {
    add(absl::StrCat("((", options[0]->sql, ") AND (", options[1]->sql, "))"),
        scores[0] + scores[1]);
  }
  if (score.any.empty()) {
    add(absl::StrCat("(", absl::StrJoin(none, " AND "), ")"), 0);
  }
  if (groups.size() == 1) {
    out.score = groups.front().score;
    out.score_sql.clear();
    groups.clear();
    return;
  }
  const auto best = absl::c_max_element(scores) - scores.begin();
  if (out.total.value_or(kFewHits) < kFewHits ||
      (whole &&
       counted.at(options[best]->rarity.front().term).docs < kFewHits)) {
    groups.clear();
    return;
  }
  for (auto& group : groups) {
    group.where =
      !score.any.empty()
        ? absl::StrReplaceAll(
            where, {{score.any, absl::StrCat("(", group.where, ")")}})
      : where == "TRUE" ? std::move(group.where)
                        : absl::StrCat("(", where, ") AND (", group.where, ")");
  }
  absl::c_sort(groups, [](const ScoreGroup& l, const ScoreGroup& r) {
    return l.score > r.score;
  });
}

void FinishQuery(Clause clause, std::optional<float> min_score,
                 SearchRequest& out) {
  auto& score = clause.score;
  // Nothing to count terms for without hits, or in a sort without the score.
  const bool shown =
    out.size != 0 && (out.explain || out.sort_fields.empty() ||
                      absl::c_any_of(out.sort_fields, &SortField::is_score));
  const bool varies =
    (shown && !score.varying.empty()) ||
    (min_score && (!score.varying.empty() || !score.rarity.empty()));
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
    const auto counted = CountTerms(score, clause.sql, out);
    if (counted && !clause.ranks && !min_score) {
      GroupByScore(score, *counted, clause.sql, out);
    }
  } else {
    out.score = score.constant + score.flat;
  }
  out.where = clause.sql == "TRUE" ? "" : std::move(clause.sql);
  out.optional = std::move(clause.optional);
  out.uses_match = clause.uses_match;
  out.ranks = clause.ranks;
  out.has_min_score = min_score.has_value();
  out.lookups.terms.clear();
}

Scope UnscoredScope(const FieldTypes& fields, SearchRequest& request) {
  return {.fields = fields,
          .index = request.index,
          .lookups = &request.lookups,
          .scoring = Scoring::None};
}

Clause TranslateJson(std::string_view text, const Scope& scope) {
  utils::JsonParser json;
  JsonValue query;
  if (json.Parse(text) != simdjson::SUCCESS ||
      json.Document().get_value().get(query) != simdjson::SUCCESS) {
    Fail("malformed query");
  }
  return TranslateQuery(query, scope);
}

// q of the URL and the parameters that go with it, as a query; empty = none.
std::string ReadUrlQuery(std::span<const HttpParam> query) {
  static constexpr std::pair<std::string_view, std::string_view> kParameters[] =
    {
      {"q", "query"},
      {"df", "default_field"},
      {"default_operator", "default_operator"},
      {"lenient", "lenient"},
      {"analyze_wildcard", "analyze_wildcard"},
      {"analyzer", "analyzer"},
    };
  utils::JsonBuilder clause;
  bool asks = false;
  std::string_view other;
  for (const auto& [name, key] : kParameters) {
    const auto param = absl::c_find_if(
      query, [&](const HttpParam& entry) { return entry.name == name; });
    if (param == query.end()) {
      continue;
    }
    if (name == "q") {
      asks = true;
    } else {
      other = name;
    }
    clause.AppendRaw(clause.Size() == 0 ? R"({"query_string":{)" : ",");
    clause.AppendQuoted(key);
    clause.AppendRaw(":");
    const bool flag = name == "lenient" || name == "analyze_wildcard";
    const auto value =
      param->value.empty() && flag ? std::string_view{"true"} : param->value;
    if (flag && (value == "true" || value == "false")) {
      clause.AppendRaw(value);
    } else {
      clause.AppendQuoted(value);
    }
  }
  if (!asks && !other.empty()) {
    Fail(absl::StrCat("request contains parameters [", other,
                      "] but missing query string parameter 'q'."));
  }
  if (!asks) {
    return {};
  }
  clause.AppendRaw("}}");
  return std::string{clause.View()};
}

// The body's query, which the one of the URL replaces.
template<typename F>
void ReadQuery(std::string_view body, std::string_view url_query,
               const Scope& scope, std::optional<float> min_score,
               bool required, SearchRequest& out, F&& read) {
  bool given = !url_query.empty();
  auto clause = ColumnClause(scope, "TRUE");
  ReadBody(body, [&](JsonObject& object) {
    for (auto entry : object) {
      const auto key = Key(entry);
      if (key == "query") {
        clause = TranslateQuery(Value(entry), scope);
        given = true;
      } else if (!read(key, Value(entry))) {
        Fail(absl::StrCat("request does not support [", key, "]"),
             "parsing_exception");
      }
    }
  });
  if (!url_query.empty()) {
    clause = TranslateJson(url_query, scope);
  }
  if (required && !given) {
    Fail("Validation Failed: 1: query is missing;",
         "action_request_validation_exception");
  }
  FinishQuery(std::move(clause), min_score, out);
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

struct Knn {
  std::string field;
  std::string vector;
  std::optional<int64_t> k;
  std::optional<int64_t> candidates;
  std::optional<double> similarity;
  std::optional<Clause> filter;
  double boost = 1;
};

double ReadNumber(JsonValue value, std::string_view what) {
  double number = 0;
  if (!absl::SimpleAtod(Text(value, what), &number)) {
    Fail(absl::StrCat("[knn] failed to parse field [", what, "]"),
         "x_content_parse_exception");
  }
  return number;
}

Knn ReadKnnSearch(JsonValue value, const Scope& scope) {
  constexpr std::string_view kWhat = "knn";
  Knn knn;
  for (auto param : Object(value, kWhat)) {
    const auto key = std::string{Key(param)};
    auto given = Value(param);
    if (key == "field") {
      knn.field = String(given, key);
    } else if (key == "query_vector") {
      if (Type(given, key) != simdjson::ondemand::json_type::array) {
        Fail("a [query_vector] that isn't an array is not supported yet");
      }
      std::vector<std::string> values;
      ForEachElement(given, key, [&](JsonValue item) {
        double number = 0;
        if (Type(item, key) == simdjson::ondemand::json_type::null ||
            !absl::SimpleAtod(Text(item, key), &number)) {
          Fail("[knn] failed to parse field [query_vector]",
               "x_content_parse_exception");
        }
        values.push_back(NumberSql(number));
      });
      knn.vector = absl::StrCat("[", absl::StrJoin(values, ","), "]");
    } else if (key == "k") {
      knn.k = Int(given, key);
    } else if (key == "num_candidates") {
      knn.candidates = Int(given, key);
    } else if (key == "similarity") {
      knn.similarity = ReadNumber(given, key);
    } else if (key == "boost") {
      knn.boost = ReadBoost(given, kWhat);
    } else if (key == "filter") {
      const Scope unscored{.fields = scope.fields,
                           .index = scope.index,
                           .lookups = scope.lookups,
                           .scoring = Scoring::None};
      auto filters = TranslateGroup(given, unscored, key);
      if (!filters.empty()) {
        knn.filter = AllOf(unscored, std::move(filters));
      }
    } else if (key == "query_vector_builder" || key == "visit_percentage" ||
               key == "rescore_vector" || key == "inner_hits" ||
               key == "_name") {
      Fail(absl::StrCat("[knn] parameter [", key, "] is not supported yet"));
    } else {
      Fail(absl::StrCat("[knn] unknown field [", key, "]"),
           "x_content_parse_exception");
    }
  }
  if (knn.field.empty()) {
    Fail("Required [field]");
  }
  if (knn.vector.empty()) {
    Fail("either [query_vector_builder] or [query_vector] must be provided");
  }
  return knn;
}

std::optional<Knn> ReadKnn(JsonValue value, const Scope& scope) {
  if (Type(value, "knn") == simdjson::ondemand::json_type::object) {
    return ReadKnnSearch(value, scope);
  }
  std::optional<Knn> knn;
  ForEachElement(value, "knn", [&](JsonValue item) {
    if (knn) {
      Fail("several [knn] searches are not supported yet");
    }
    knn = ReadKnnSearch(item, scope);
  });
  return knn;
}

void FinishKnn(Knn knn, std::optional<float> min_score,
               const FieldTypes& fields, SearchRequest& out) {
  constexpr int64_t kMaxCandidates = 10000;
  const auto k = knn.k.value_or(out.size);
  const auto candidates = knn.candidates.value_or(
    k > kMaxCandidates ? kMaxCandidates : std::min(k + k / 2, kMaxCandidates));
  if (k < 1) {
    Fail("[k] must be greater than 0");
  }
  if (candidates < k) {
    Fail("[num_candidates] cannot be less than [k]");
  }
  if (candidates > kMaxCandidates) {
    Fail("[num_candidates] cannot exceed [10000]");
  }
  const auto field = FindField(fields, knn.field);
  FinishQuery(knn.filter ? *std::move(knn.filter) : Clause{"TRUE"},
              std::nullopt, out);
  out.nearest.emplace();
  if (field.kind == FieldKind::Unmapped) {
    out.where = kMatchNone;
    return;
  }
  const auto fail = [](auto... reason) {
    Fail(absl::StrCat("failed to create query: ", reason...),
         "query_shard_exception");
  };
  if (field.kind != FieldKind::Vector) {
    fail("[knn] queries are only supported on [dense_vector] fields");
  }
  const auto& type = fields.find(field.name)->second;
  const auto& similarity = type.similarity;
  const auto dims = type.dims;
  if (similarity.empty()) {
    fail("to perform knn search on field [", field.name,
         "], its mapping must have [index] set to [true]");
  }
  const auto given =
    knn.vector == "[]" ? 0 : absl::c_count(knn.vector, ',') + 1;
  if (given != dims) {
    fail("The query vector has a different number of dimensions [", given,
         "] than the document vectors [", dims, "].");
  }
  std::vector<float> vector(dims);
  auto problem = connector::ReadEsVector(knn.vector, vector);
  if (problem.empty()) {
    problem = connector::EsVectorProblem(similarity, vector);
  }
  if (!problem.empty()) {
    fail(problem);
  }
  struct Measure {
    std::string_view op;
    std::string_view score;       // of the distance $0
    std::string_view similarity;  // of the distance $0
    bool closer_below = false;
  };
  const auto measure = [&] -> Measure {
    if (similarity == "l2_norm") {
      return {"<->", "1 / (1 + $0 * $0)", "$0", true};
    }
    if (similarity == "cosine") {
      return {"<=>", "(2 - $0) / 2", "1 - $0"};
    }
    if (similarity == "dot_product") {
      return {"<#>", "greatest((1 - $0) / 2, 0)", "-$0"};
    }
    return {"<#>", "CASE WHEN $0 > 0 THEN 1 / (1 + $0) ELSE 1 - $0 END", "-$0"};
  }();
  out.score = 0;
  out.score_sql =
    absl::StrCat("(", absl::Substitute(measure.score, kDistanceColumn), ")");
  if (knn.boost != 1) {
    absl::StrAppend(&out.score_sql, " * ", NumberSql(knn.boost));
  }
  out.uses_match |= type.indexed;
  auto& nearest = *out.nearest;
  nearest.distance = absl::StrCat(field.column, " ", measure.op, " ",
                                  knn.vector, "::FLOAT[", dims, "]");
  nearest.k = k;
  nearest.candidates = knn.candidates ? candidates : k;
  // A search without a graph finds the documents without a vector last.
  nearest.condition = absl::StrCat(kDistanceColumn, " <= 'Infinity'::FLOAT");
  if (knn.similarity) {
    absl::StrAppend(&nearest.condition, " AND (",
                    absl::Substitute(measure.similarity, kDistanceColumn),
                    ")::FLOAT", measure.closer_below ? " <= " : " >= ",
                    NumberSql(measure.closer_below ? std::abs(*knn.similarity)
                                                   : *knn.similarity),
                    "::FLOAT");
  }
  if (min_score) {
    absl::StrAppend(&nearest.condition, " AND (", out.score_sql,
                    ")::FLOAT >= ", NumberSql(*min_score), "::FLOAT");
    out.has_min_score = true;
  }
}

// What of the body and the parameters is right or wrong without the index.
void ReadSearch(std::string_view body, std::span<const HttpParam> query,
                const FieldTypes& fields, bool plain_total,
                SearchRequest& out) {
  const Scope scope{
    .fields = fields, .index = out.index, .lookups = &out.lookups};
  auto clause = ColumnClause(scope, "TRUE");
  std::optional<float> min_score;
  std::optional<Knn> knn;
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
        clause = TranslateJson(out.query_raw, scope);
      } else if (key == "knn") {
        knn = ReadKnn(Value(entry), scope);
      } else if (key == "aggs" || key == "aggregations") {
        const auto filters = UnscoredScope(fields, out);
        for (auto agg : Object(Value(entry), key)) {
          out.aggs.push_back(
            TranslateAggregation(Key(agg), Value(agg), filters));
        }
      } else if (key == "min_score") {
        min_score = ReadMinScore(Text(Value(entry), key));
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
    ApplyStoredFields(fields, out);
  }
  if (auto url_query = ReadUrlQuery(query); !url_query.empty()) {
    out.query_raw = std::move(url_query);
    clause = TranslateJson(out.query_raw, scope);
  }
  if (knn) {
    if (!out.query_raw.empty()) {
      Fail("[knn] together with [query] is not supported yet");
    }
    FinishKnn(*std::move(knn), min_score, fields, out);
  } else {
    FinishQuery(std::move(clause), min_score, out);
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
      field.column = WholeScoreSql(out);
      field.shown = field.column;
    }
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
          } else if (key == "format") {
            out[name].format = std::string_view{param.value().get_string()};
          } else if (key == "indexed") {
            out[name].indexed = bool{param.value().get_bool()};
          } else if (key == "store") {
            out[name].store = bool{param.value().get_bool()};
          } else if (key == "path") {
            out[name].target = std::string_view{param.value().get_string()};
          } else if (key == "value") {
            out[name].value = std::string_view{param.value().get_string()};
          } else if (key == "similarity") {
            out[name].similarity = std::string_view{param.value().get_string()};
          } else if (key == "dims") {
            out[name].dims = int64_t{param.value().get_int64()};
          } else if (key == "scaling_factor") {
            out[name].scaling_factor = double{param.value().get_double()};
          } else if (key == "dictionary") {
            out[name].dictionary = std::string_view{param.value().get_string()};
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
                const std::string_view parameter{option.unescaped_key()};
                if (parameter == "ignore_above") {
                  alias.ignore_above =
                    absl::StrCat(int64_t{option.value().get_int64()});
                } else if (parameter == "indexed") {
                  alias.indexed = bool{option.value().get_bool()};
                } else if (parameter == "store") {
                  alias.store = bool{option.value().get_bool()};
                } else if (parameter == "type") {
                  alias.type = std::string_view{option.value().get_string()};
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
  for (auto& [name, field] : out) {
    if (!field.target.empty()) {
      auto target = std::move(field.target);
      field = out.at(target);
      if (field.column.empty()) {
        field.column = target;
      }
      field.target = std::move(target);
    }
  }
  return true;
}

bool ParseSearchBody(std::string_view body, std::span<const HttpParam> query,
                     const FieldTypes& fields, bool plain_total,
                     SearchRequest& out, HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    ReadSearch(body, query, fields, plain_total, out);
    out.any_order = out.sort_fields.size() == 1 &&
                    out.sort_fields.front().name == "_doc" &&
                    !out.sort_fields.front().descending;
    if (out.any_order && !out.cursor.empty()) {
      Fail(
        "[search_after] is not supported for [_doc] alone, which leaves the "
        "order of the hits open: sort by [_shard_doc], or use a scroll");
    }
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
  return query_json.empty() || Guarded(writer, [&] {
           FinishQuery(TranslateJson(query_json, UnscoredScope(fields, out)),
                       std::nullopt, out);
         });
}

bool TranslateFilters(std::string_view filters_json, const FieldTypes& fields,
                      SearchRequest& request, std::vector<Filter>& out,
                      HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    utils::JsonParser json;
    JsonValue filters;
    if (json.Parse(filters_json) != simdjson::SUCCESS ||
        json.Document().get_value().get(filters) != simdjson::SUCCESS) {
      Fail("malformed alias filter");
    }
    ForEachElement(filters, "filter", [&](JsonValue filter) {
      auto clause = TranslateQuery(filter, UnscoredScope(fields, request));
      out.emplace_back(std::move(clause.sql), clause.uses_match,
                       clause.indexed);
    });
  });
}

std::string QueryError(std::string_view query, std::string_view mappings) {
  FieldTypes fields;
  if (!ParseFieldTypes(mappings, fields)) {
    return "malformed index mapping";
  }
  try {
    SearchRequest request;
    TranslateJson(query, UnscoredScope(fields, request));
  } catch (const DslError& e) {
    return e.reason;
  } catch (const std::exception& e) {
    return e.what();
  }
  return {};
}

std::string AnyFilterSql(std::span<const Filter> filters, bool ranks,
                         absl::FunctionRef<std::string(const Filter&)> sql) {
  if (filters.size() == 1) {
    const auto only = sql(filters.front());
    return absl::StrCat("(", ranks ? RankedSql(only) : only, ")");
  }
  const auto any =
    absl::StrJoin(filters, " OR ", [&](std::string* out, const Filter& filter) {
      absl::StrAppend(out, "(",
                      absl::StrReplaceAll(sql(filter), {{kUnscored, ""}}), ")");
    });
  return ranks && absl::c_all_of(filters, &Filter::indexed)
           ? absl::StrCat("(", any, ")::score(NULL)")
           : any;
}

std::string TotalScoreSql(bool ranks, std::string_view score) {
  if (score == "0" || score.empty()) {
    return ranks ? "BM25(t.tableoid)" : "0::FLOAT";
  }
  return absl::StrCat("(", ranks ? "BM25(t.tableoid) + " : "", score,
                      ")::FLOAT");
}

std::string UnboostedSql(std::string_view where) {
  std::string sql;
  for (auto at = where.find(kBoost); at != where.npos;
       at = where.find(kBoost)) {
    absl::StrAppend(&sql, where.substr(0, at));
    where.remove_prefix(at + kBoost.size());
    const std::string_view end = where.starts_with("::score") ? "')" : ")";
    where.remove_prefix(where.find(end) + end.size());
  }
  return absl::StrCat(sql, where);
}

std::string WholeScoreSql(const SearchRequest& request) {
  auto sum = request.score_sql;
  if (request.score != 0) {
    AddTerm(sum, NumberSql(request.score));
  }
  return TotalScoreSql(request.ranks, sum);
}

bool ParseCountBody(std::string_view body, std::span<const HttpParam> query,
                    const FieldTypes& fields, SearchRequest& out,
                    HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    const auto url_query = ReadUrlQuery(query);
    if (!url_query.empty() && !body.empty()) {
      Fail("request contains unrecognized parameter: [q]");
    }
    std::optional<float> min_score;
    if (const auto text = FindParam(query, "min_score"); !text.empty()) {
      min_score = ReadMinScore(text);
    }
    auto scope = UnscoredScope(fields, out);
    if (min_score) {
      scope.scoring = Scoring::Scored;
    }
    ReadQuery(body, url_query, scope, min_score, /*required=*/false, out,
              [](std::string_view, JsonValue) { return false; });
  });
}

std::string ConflictsError(std::string_view conflicts) {
  return conflicts == "proceed" || conflicts == "abort"
           ? std::string{}
           : absl::StrCat(
               "conflicts may only be \"proceed\" or \"abort\" but "
               "was [",
               conflicts, "]");
}

bool ParseDeleteBody(std::string_view body, std::span<const HttpParam> query,
                     const FieldTypes& fields, SearchRequest& out,
                     std::optional<int64_t>& max_docs,
                     HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    ReadQuery(body, ReadUrlQuery(query), UnscoredScope(fields, out),
              std::nullopt, /*required=*/true, out,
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
  });
}

bool ParseExplainBody(std::string_view body, std::span<const HttpParam> query,
                      const FieldTypes& fields, SearchRequest& out,
                      HttpResponseWriter& writer) {
  return Guarded(writer, [&] {
    ReadQuery(body, body.empty() ? ReadUrlQuery(query) : std::string{},
              {.fields = fields, .index = out.index, .lookups = &out.lookups},
              std::nullopt, /*required=*/true, out,
              [](std::string_view, JsonValue) { return false; });
  });
}

}  // namespace sdb::network::http::es
