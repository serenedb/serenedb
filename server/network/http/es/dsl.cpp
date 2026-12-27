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

#include "network/http/es/dsl.hpp"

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
#include <expected>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/common/text_parse.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/utils/utf8_character_utils.hpp>
#include <optional>
#include <ranges>
#include <span>
#include <string_view>

#include "connector/functions/es.hpp"
#include "connector/functions/es_analyzer.hpp"
#include "connector/functions/es_common.hpp"
#include "connector/functions/es_geo.hpp"
#include "connector/functions/es_ip.hpp"
#include "connector/functions/es_mapping.hpp"
#include "connector/functions/es_number.hpp"
#include "connector/functions/es_vector.hpp"
#include "network/http/common.hpp"
#include "network/http/es/common.hpp"
#include "network/http/es/dsl_error.hpp"
#include "network/http/es/function_score.hpp"
#include "network/http/es/indices.hpp"
#include "network/http/es/json_value.hpp"
#include "network/http/es/lucene_query.hpp"
#include "network/http/es/lucene_regexp.hpp"
#include "network/http/es/parameters.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::network::http::es {
namespace {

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

constexpr std::string_view kMetadata[] = {
  "_doc_count", "_feature",        "_field_names", "_id",      "_ignored",
  "_index",     "_ignored_source", "_index_mode",  "_routing", "_nested_path",
  "_seq_no",    "_source",         "_tier",        "_version",
};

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
  std::string_view subfield;
  if (name == "_id") {
    field.type = "keyword";
  } else if (it != fields.end()) {
    field.type = it->second.type;
    field.ignore_above = it->second.ignore_above;
    const auto& type = it->second;
    field.format = field.type == "date_nanos" && type.format.empty()
                     ? connector::kEsNanosFormat
                     : std::string_view{type.format};
    field.dictionary = type.dictionary;
    field.search_dictionary =
      type.search_dictionary.empty() ? type.dictionary : type.search_dictionary;
    field.quote_dictionary = type.quote_dictionary.empty()
                               ? field.search_dictionary
                               : std::string_view{type.quote_dictionary};
    field.normalization = type.normalization;
    // The index finds the nearest vectors, but not those that there are.
    field.indexed = type.indexed && field.type != connector::kEsVectorType;
    field.positions = type.positions;
    field.scorer = type.scorer;
    field.factor = type.scaling_factor;
    field.searchable =
      field.indexed || (type.doc_values && field.type != "text");
    subfield = type.subfield;
    if (field.type == "constant_keyword") {
      field.constant = type.value;
      field.column = absl::StrCat(
        "CAST(", field.constant.empty() ? "NULL" : SqlLiteral(field.constant),
        " AS VARCHAR)");
    } else if (!type.column.empty()) {
      field.column = SqlIdentifier(it->second.column);
    }
  } else if (name.starts_with('_') && name != "_routing" &&
             name != "_nested_path" && absl::c_linear_search(kMetadata, name)) {
    Fail(absl::StrCat("the metadata field [", name, "] is not supported yet"));
  }
  if (!field.type.empty()) {
    field.kind = KindOf(field.type);
    field.flat = field.type == "match_only_text" || field.type == "wildcard" ||
                 field.type == "constant_keyword";
    if (field.flat) {
      field.scorer = "constant(1)";
    }
  }
  if (field.kind == FieldKind::Geo) {
    field.sql = connector::EsLatitudeSql(field.column);
    field.term = field.sql;
    return field;
  }
  field.sql = !subfield.empty() ? absl::StrCat("sdb_es_text(", field.column,
                                               ", ", SqlLiteral(subfield), ")")
              : field.ignore_above.empty()
                ? field.column
                : absl::StrCat("sdb_es_keyword(", field.column, ", ",
                               field.ignore_above, ")");
  field.term = [&] {
    if (field.indexed && field.kind == FieldKind::Boolean) {
      return absl::StrCat(connector::kEsBooleanFunction, "(", field.column,
                          ")");
    }
    if (field.indexed && field.kind == FieldKind::Keyword &&
        field.ignore_above.empty() && field.column != SqlIdentifier(name)) {
      return absl::StrCat(connector::kEsKeywordFunction, "(", field.column,
                          ", ", connector::kEsNoIgnoreAbove, ")");
    }
    return field.sql;
  }();
  if (!field.normalization.empty()) {
    field.sql =
      connector::EsNormalizedSql(std::move(field.sql), field.normalization);
    field.term =
      connector::EsNormalizedSql(std::move(field.term), field.normalization);
  }
  return field;
}

// A term as the index has it, for the clauses that Elasticsearch normalizes but
// doesn't split into words.
std::string NormalizedTerm(const Field& field, std::string_view term) {
  // The filters of an analyzer follow its tokenizer in the name.
  const std::vector<std::string_view> filters =
    absl::StrSplit(field.kind == FieldKind::Text ? field.search_dictionary
                                                 : field.normalization,
                   '_');
  std::string out{term};
  if (absl::c_linear_search(filters, "lowercase")) {
    out.clear();
    for (const auto cp : ToCodePoints(term)) {
      AppendCodePoint(out, irs::utf8_utils::CharToLowerSimple(cp));
    }
  }
  return absl::c_linear_search(filters, "asciifolding")
           ? connector::EsAsciiFolded(out)
           : out;
}

// Term-level clauses take a word of a text as it is.
std::string ExactTerm(const Field& field, std::string_view term) {
  return field.kind == FieldKind::Text ? std::string{term}
                                       : NormalizedTerm(field, term);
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
  const bool as_text = field.kind != FieldKind::Number;
  return ExactOperand(as_text ? SqlLiteral(json) : std::string{json});
}

// read parses a format, which can be wrong.
template<typename F>
auto WithFormat(F&& read) {
  try {
    return read();
  } catch (const irs::SqlException& error) {
    Fail(error.error().errmsg);
  }
}

connector::EsDateFormat ParseFormat(std::string_view format) {
  return WithFormat([&] { return connector::EsDateFormat{format}; });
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

std::expected<connector::EsDate, std::string> QueryDate(std::string_view text,
                                                        const Field& field) {
  return WithFormat([&] {
    return connector::ReadEsQueryDate(text, field.format, field.dates);
  });
}

std::expected<connector::EsNanos, std::string> QueryNanos(std::string_view text,
                                                          const Field& field) {
  return WithFormat([&] {
    return connector::ReadEsQueryNanos(text, field.format, field.dates);
  });
}

Operand DateOperand(std::string_view text, const Field& field) {
  if (IsNanos(field)) {
    const auto date = QueryNanos(text, field);
    if (!date) {
      Fail(date.error(), "parse_exception");
    }
    return NanosOperand(text, *date);
  }
  const auto date = QueryDate(text, field);
  if (!date) {
    Fail(date.error(), "parse_exception");
  }
  return {DateLiteral(date->first), DateLiteral(date->last)};
}

constexpr std::string_view kInfinite = "'Infinity'::FLOAT";

bool IsWhole(const Field& field) {
  return field.type == "long" || field.type == "integer" ||
         field.type == "short" || field.type == "byte";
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
    const auto refused =
      absl::StrCat("failed to create query: For input string: \"", text, "\"");
    if (!connector::ReadEsDecimal(number)) {
      Fail(refused, "query_shard_exception");
    }
    auto operand = NumberOperand(number, field);
    const bool is_long = field.type == "long";
    if (number.size() != text.size() &&
        (is_long || field.type == "unsigned_long")) {
      operand.term = "-1";
      operand.refused = refused;
      if (is_long) {
        RequireValue(operand);
      }
    }
    return operand;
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
  return ExactOperand(SqlLiteral(NormalizedTerm(field, text)));
}

// Writes a number that a query compares with an integer field as an integer.
// The index can't compare it otherwise. False if no integer of the type equals
// it.
bool FitsInteger(const Field& field, Operand& number) {
  if (!IsWhole(field)) {
    return true;
  }
  int64_t value = 0;
  const bool written = absl::SimpleAtoi(number.first, &value);
  if (!written) {
    double real = 0;
    if (!absl::SimpleAtod(number.first, &real) || real != std::trunc(real) ||
        !(real >= -0x1p63 && real < 0x1p63)) {
      return false;
    }
    value = static_cast<int64_t>(real);
  }
  if (field.type == "byte"      ? !std::in_range<int8_t>(value)
      : field.type == "short"   ? !std::in_range<int16_t>(value)
      : field.type == "integer" ? !std::in_range<int32_t>(value)
                                : false) {
    return false;
  }
  if (!written) {
    number = ExactOperand(absl::StrCat(value));
  }
  return true;
}

constexpr std::string_view kEpochMillis = "epoch_millis";

// The date as a query names its format.
Field InFormat(Field field, std::string_view format) {
  field.format = format;
  field.in_format = true;
  return field;
}

Operand JsonNumberOperand(JsonValue value, const Field& field) {
  const auto token = NumberToken(value, field.name);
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

// What the clauses that the index doesn't score add to the score of a hit.
struct Score {
  double constant = 0;
  // Differs between hits, as SQL.
  std::string varying = {};
};

struct Clause {
  // Adds a score of its own where it holds.
  struct Term {
    std::string field;
    Condition condition;
    bool indexed = false;
  };

  Condition condition;
  // Only the relation of the inverted index can evaluate it.
  bool uses_match = false;
  // The inverted index answers all of it, so it can also score it.
  bool indexed = false;
  // Always true and adds the scores of optional clauses.
  Condition optional;
  Score score = {};
  IndexScore index_score = IndexScore::None;
  // An OR whose branches an OR around it would take for its own.
  bool open_or = false;
  // Not set if the score is anything but their sum.
  std::optional<std::vector<Term>> terms = {{}};

  bool Ranks() const { return index_score != IndexScore::None; }
};

Clause MatchNone() { return {.condition = Condition::None()}; }

enum class Scoring : uint8_t {
  Scored,
  // A filter of a query that scores: the index has to be told not to.
  Hidden,
  // Nobody asks for the score.
  None,
};

// Leaves room for what a score multiplies it with and for the sum of scores.
constexpr double kMaxBoost = 1e30;

double CheckedBoost(double boost) {
  if (!std::isfinite(static_cast<float>(boost))) {
    Fail(absl::StrCat(
           "failed to create query: boost must be a positive float, got ",
           std::isnan(boost) ? "NaN" : "Infinity"),
         "query_shard_exception");
  }
  if (boost > kMaxBoost) {
    Fail("a [boost] above 1e30 is not supported yet");
  }
  return boost;
}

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

Field FindField(const Scope& scope, std::string_view name) {
  if (name == "_index") {
    return {.name = name,
            .kind = FieldKind::Keyword,
            .type = "constant_keyword",
            .flat = true,
            .constant = scope.index};
  }
  auto field = FindField(scope.fields, name);
  field.dates = scope.dates;
  return field;
}

// Elasticsearch's BM25 keeps the factor k1 + 1 that Lucene and we leave out.
constexpr double kScoreFactor = 2.2;

std::string TextRelation(std::string_view index) {
  return absl::StrCat("\"es\".", SqlIdentifier(absl::StrCat(
                                   index, connector::kEsTextIndexSuffix)));
}

void AddTerm(std::string& sum, std::string_view term) {
  absl::StrAppend(&sum, sum.empty() ? "" : " + ", term);
}

std::string ScoreSql(const Score& score) {
  std::string sum;
  if (score.constant != 0) {
    sum = NumberSql(score.constant);
  }
  if (!score.varying.empty()) {
    AddTerm(sum, score.varying);
  }
  return sum.empty() ? "0" : sum;
}

Condition ScoringSql(std::string_view sql) {
  return Condition::Only(Condition::Use::Score, sql);
}

// Follows a condition that a scan of the column answers faster than the index,
// and hides it from the index.
Condition ColumnScan() {
  return Condition::Only(Condition::Use::Scan, " IS TRUE");
}

Clause ColumnClause(const Scope& scope, Condition condition,
                    bool indexed = false) {
  Clause out{.condition = std::move(condition), .indexed = indexed};
  if (scope.Scored()) {
    out.score.constant = scope.boost;
    if (!out.condition.MatchesAll()) {
      out.terms.reset();
    }
  }
  return out;
}

// Whether documents that match the clause score more than those that don't.
void AddsScore(const Scope& scope, const Field& field, Clause& clause) {
  if (scope.boost > 0 && (field.scorer.empty() || field.flat)) {
    clause.terms = {
      {{std::string{field.name}, clause.condition, clause.indexed}}};
  }
}

Clause MatchAll(const Scope& scope) {
  return ColumnClause(scope, {}, /*indexed=*/true);
}

bool IsConstant(const Field& field) { return field.type == "constant_keyword"; }

Clause ConstantClause(const Scope& scope, const Field& field, bool matches) {
  return matches && !field.constant.empty() ? MatchAll(scope) : MatchNone();
}

bool HasConstant(const Field& field, const Operand& value) {
  return value.first == SqlLiteral(field.constant);
}

Condition NullChecked(const Scope& scope, const Field& field,
                      Condition condition) {
  if (scope.negated) {
    condition.Append(absl::StrCat(" AND ", field.term, " IS NOT NULL"));
  }
  return condition;
}

void AddMark(const Scope& scope, const Field& field,
             const Condition& condition) {
  if (scope.marks != nullptr && field.kind == FieldKind::Keyword) {
    scope.marks->push_back(
      {.field = field.term, .sql = condition.Sql(Condition::Use::Filter)});
  }
}

// A condition on the terms of a text.
std::string MatchSql(const Scope& scope, const Field& field,
                     std::string_view query) {
  if (scope.marks != nullptr && field.kind == FieldKind::Text) {
    scope.marks->push_back({
      .field = field.term,
      .dictionary = std::string{field.dictionary},
      .sql = std::string{query},
    });
  }
  return absl::StrCat(field.term, " @@ ", query);
}

// A condition on the values of a field, which scores its boost.
Clause FieldClause(const Scope& scope, const Field& field,
                   Condition condition) {
  if (field.kind == FieldKind::Unmapped) {
    return MatchNone();
  }
  AddMark(scope, field, condition);
  auto out = ColumnClause(
    scope, NullChecked(scope, field, std::move(condition)), field.indexed);
  if (scope.Scored()) {
    AddsScore(scope, field, out);
  }
  return out;
}

// A condition on the terms of a field, which the index scores.
Clause TermsClause(const Scope& scope, const Field& field, Condition condition,
                   IndexScore score) {
  if (field.kind == FieldKind::Unmapped) {
    return MatchNone();
  }
  AddMark(scope, field, condition);
  Clause out{.condition = NullChecked(scope, field, std::move(condition)),
             .uses_match = field.kind == FieldKind::Text,
             .indexed = true};
  if (scope.Scored()) {
    out.index_score = score;
    out.terms.reset();
    if (score == IndexScore::Constant) {
      AddsScore(scope, field, out);
    }
  }
  return out;
}

// An ignored value has to miss. Without an index the column is compared as it
// is, so that the scan can use the comparison, and the literal gets checked.
bool ComparesColumn(const Field& field) {
  return !field.ignore_above.empty() && !field.indexed &&
         field.normalization.empty();
}

std::string EqualitySql(const Field& field, const std::string& literal) {
  if (!ComparesColumn(field)) {
    return absl::StrCat(field.term, " = ", literal);
  }
  return absl::StrCat(field.column, " = ", literal, " AND sdb_es_keyword(",
                      literal, ", ", field.ignore_above, ") IS NOT NULL");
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

// The words of the text. The analyzers that every index has run here, a
// statement asks for the others.
std::vector<std::string> Analyze(const Scope& scope,
                                 std::string_view dictionary,
                                 std::string_view text) {
  if (dictionary != connector::kEsStandardDictionary) {
    const auto* const rows = Lookup(
      scope, absl::StrCat(
               "SELECT unnest(ts_lexize(",
               SqlLiteral(absl::StrCat(connector::kEsSchema, ".", dictionary)),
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
         .cache = irs::Runtime::Get().SharedObjects()});
  irs::ValueAnalyzer analyzer;
  irs::ValueTokens<> tokens;
  analyzer.Analyze(*tokenizer, duckdb::string_t::Unsafe(text), tokens);
  return tokens.terms() | std::views::transform([](duckdb::string_t word) {
           return std::string{word.AsView()};
         }) |
         std::ranges::to<std::vector>();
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

struct TextSql {
  std::string sql;
  bool plain = false;  // a string
};

// slop = by how many places the words may be moved in all.
std::string PhraseSql(std::string_view text, int64_t slop) {
  return absl::StrCat("ts_phrase(", SqlLiteral(text),
                      slop == 0 ? "" : absl::StrCat(", slop := ", slop), ")");
}

int64_t CheckedSlop(int64_t slop) {
  if (slop < 0) {
    Fail("No negative slop allowed.");
  }
  if (slop > irs::ByPhraseOptions::kMaxSlop) {
    Fail(absl::StrCat("[slop] is limited to ", irs::ByPhraseOptions::kMaxSlop));
  }
  return slop;
}

// The engine counts a word once however often the query repeats it, so the
// repeated ones follow in queries of their own.
TextSql TextQuery(const Scope& scope, const Field& field, std::string_view text,
                  TextMatch match, int64_t slop) {
  if (match == TextMatch::Phrase) {
    return {PhraseSql(text, slop)};
  }
  const std::string_view query =
    match == TextMatch::All ? "plainto_tsquery(" : "ts_tokenize(";
  std::vector<std::string> repeats;
  if (scope.Scored()) {
    auto words = Analyze(scope, field.dictionary, text);
    absl::c_sort(words);
    size_t seen = 0;
    for (size_t i = 1; i < words.size(); ++i) {
      seen = words[i] == words[i - 1] ? seen + 1 : 0;
      if (seen > repeats.size()) {
        repeats.emplace_back();
      }
      if (seen > 0) {
        absl::StrAppend(&repeats[seen - 1],
                        repeats[seen - 1].empty() ? "" : " ", words[i]);
      }
    }
  }
  if (repeats.empty()) {
    return match == TextMatch::Any && IsPlainText(text) &&
               scope.marks == nullptr
             ? TextSql{SqlLiteral(text), true}
             : TextSql{absl::StrCat(query, SqlLiteral(text), ")")};
  }
  auto sql = absl::StrCat(match == TextMatch::All ? "ts_all([" : "ts_any([",
                          query, SqlLiteral(text), ")");
  for (const auto& repeat : repeats) {
    absl::StrAppend(&sql, ", ", query, SqlLiteral(repeat), ")");
  }
  sql += "])";
  return {std::move(sql)};
}

// What a term of the field scores, times the boost.
void AddBoost(const Scope& scope, const Field& field, Condition& condition) {
  if (!scope.Scored()) {
    return;
  }
  double factor = field.scorer.empty() ? kScoreFactor : 1;
  if (auto arguments = field.scorer;
      absl::ConsumePrefix(&arguments, "constant(") ||
      absl::ConsumePrefix(&arguments, "bm25(")) {
    std::ignore = absl::SimpleAtod(
      arguments.substr(0, arguments.find_first_of(",)")), &factor);
    if (field.scorer.starts_with("constant(")) {
      condition.Append(ScoringSql(absl::StrCat(
        "::score('constant(", NumberSql(factor * scope.boost), ")')")));
      return;
    }
    factor += 1;
  }
  condition.Append(ScoringSql(
    absl::StrCat("::boost(", NumberSql(factor * scope.boost), ")",
                 field.scorer.empty()
                   ? ""
                   : absl::StrCat("::score(", SqlLiteral(field.scorer), ")"))));
}

double ReadFactor(std::string_view text, std::string_view what) {
  const auto factor = ReadDouble(text);
  if (!factor) {
    Fail(absl::StrCat("malformed boost in [", what, "]"));
  }
  if (std::signbit(*factor) && !std::isnan(*factor)) {
    Fail(absl::StrCat("negative [boost] are not allowed in [", what,
                      "], use a value between 0 and 1 to deboost"));
  }
  return CheckedBoost(*factor);
}

double ReadBoost(JsonValue value, std::string_view what) {
  return ReadFactor(Text(value, "boost"), what);
}

// The index analyzes the text of a phrase again, which changes only words that
// it doesn't have.
std::optional<TextSql> WordsQuery(const Scope& scope, const Field& field,
                                  const std::vector<std::string>& words,
                                  TextMatch match, int64_t slop) {
  if (match == TextMatch::Phrase) {
    const auto text = absl::StrJoin(words, " ");
    if (Analyze(scope, field.dictionary, text) != words) {
      return std::nullopt;
    }
    return TextSql{PhraseSql(text, slop)};
  }
  return TextSql{absl::StrCat(
    match == TextMatch::All ? "ts_all([" : "ts_any([",
    absl::StrJoin(words, ", ",
                  [](std::string* out, const std::string& word) {
                    absl::StrAppend(out, TermQuery(SqlLiteral(word)));
                  }),
    "])")};
}

std::string BetweenSql(const Field& field, const Operand& value) {
  return value.ip ? connector::EsIpRangeSql(field.term, *value.ip)
                  : absl::StrCat(field.term, " BETWEEN ", value.first, " AND ",
                                 value.last);
}

void RequirePositions(const Field& field) {
  if (!field.positions) {
    Fail(absl::StrCat("failed to create query: field:[", field.name,
                      "] was indexed without position data; cannot run "
                      "PhraseQuery"),
         "query_shard_exception");
  }
}

Clause TextClause(const Scope& scope, const Field& field, std::string_view text,
                  TextMatch match, int64_t slop = 0) {
  const auto dictionary = match == TextMatch::Phrase ? field.quote_dictionary
                                                     : field.search_dictionary;
  const bool analyzed = dictionary != field.dictionary;
  std::vector<std::string> words;
  if (analyzed || match == TextMatch::Phrase) {
    words = Analyze(scope, dictionary, text);
    if (words.empty()) {
      return MatchNone();
    }
  }
  if (match == TextMatch::Phrase) {
    if (words.size() > 1) {
      RequirePositions(field);
    }
  }
  const auto query =
    analyzed ? WordsQuery(scope, field, words, match, slop)
             : std::optional{TextQuery(scope, field, text, match, slop)};
  if (!query) {
    return MatchNone();
  }
  auto condition = Condition::Cat("(", MatchSql(scope, field, query->sql));
  const bool plain = query->plain && field.scorer.empty();
  if (plain) {
    AddBoost(scope, field, condition);
  }
  condition.Append(")");
  if (!plain) {
    AddBoost(scope, field, condition);
  }
  return TermsClause(scope, field, std::move(condition), IndexScore::Varying);
}

Clause EqualityClause(const Scope& scope, const Field& field, Operand value) {
  if (IsConstant(field)) {
    return ConstantClause(scope, field, HasConstant(field, value));
  }
  if (!FitsInteger(field, value)) {
    return MatchNone();
  }
  if (!value.IsTerm()) {
    return FieldClause(scope, field, Condition{BetweenSql(field, value)});
  }
  auto sql = EqualitySql(field, value.Term());
  const bool has_terms =
    field.kind == FieldKind::Keyword || field.kind == FieldKind::Boolean;
  if (!has_terms || !field.indexed) {
    return FieldClause(scope, field, Condition{std::move(sql)});
  }
  auto condition = Condition::Cat("(", sql, ")");
  AddBoost(scope, field, condition);
  return TermsClause(scope, field, std::move(condition), IndexScore::Constant);
}

Clause TranslateQuery(JsonValue value, const Scope& scope);
Clause TranslateKnn(JsonValue value, const Scope& scope);
Clause TranslateFunctionScore(JsonValue value, const Scope& outer);
Clause AllOf(const Scope& scope, std::vector<Clause> clauses);
Clause AnyOf(const Scope& scope, std::vector<Clause> clauses, int64_t min_match,
             bool best, double tie = 0);
Clause LikeClause(const Scope& scope, const Field& field,
                  std::string_view pattern, bool wildcard);
int64_t MinShouldMatch(std::string_view text, int64_t count);

void RequireSearchable(const Field& field) {
  if (!field.searchable) {
    Fail(
      absl::StrCat("failed to create query: Cannot search on field [",
                   field.name, "] since it is not indexed nor has doc values."),
      "query_shard_exception");
  }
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
  const auto number = ReadDouble(text);
  if (!number || !(std::abs(*number) < 1e9)) {
    Fail(absl::StrCat("fuzziness cannot be [", text, "]."));
  }
  out.distance = static_cast<int64_t>(*number);
  if (out.distance < 0 || out.distance > 2) {
    Fail(absl::StrCat("Valid edit distances are [0, 1, 2] but was [",
                      out.distance, "]"));
  }
  return out;
}

// A match cuts a fraction off instead.
Fuzziness ReadEdits(std::string_view text) {
  if (const auto edits = ReadDouble(text);
      edits && std::isfinite(*edits) && *edits != std::trunc(*edits)) {
    Fail(absl::StrCat("fuzziness needs to be one of 0.0, 1.0 or 2.0 but was ",
                      text),
         "query_shard_exception");
  }
  return ParseFuzziness(text);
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
  auto condition = Condition::Cat(
    "(", MatchSql(scope, field, absl::StrCat("ts_any([", query, "])")), ")");
  if (field.flat && scope.Scored()) {
    condition.Append(ScoringSql("::merge('max')"));
  }
  AddBoost(scope, field, condition);
  auto out =
    TermsClause(scope, field, std::move(condition), IndexScore::Varying);
  out.uses_match = true;
  return out;
}

// The terms of the index can be read.
void RequireDictionary(const Field& field, std::string_view what) {
  if (!field.indexed) {
    Fail(absl::StrCat(what, " on the field [", field.name,
                      "], which has no index, is not supported yet"));
  }
  if (field.term != field.column) {
    Fail(absl::StrCat(what, " on the field [", field.name,
                      "], a subfield or one with [ignore_above] or "
                      "[normalizer], is not supported yet"));
  }
}

// Elasticsearch searches the closest terms of the index and scores each like
// the most frequent of them, times its similarity.
Clause FuzzyClause(const Scope& scope, const Field& field,
                   std::string_view word, const FuzzyOptions& options) {
  RequireDictionary(field, "fuzziness");
  if (scope.Scored() && !field.scorer.empty() && !field.flat) {
    Fail(absl::StrCat("fuzziness on the field [", field.name,
                      "] with a similarity is not supported yet"));
  }
  if (word.empty()) {
    return MatchNone();
  }
  const auto points = ToCodePoints(word);
  const auto distance = options.fuzziness.For(points.size());
  // Only the index has terms, a mark compares the value.
  const bool compares =
    scope.marks != nullptr && field.kind == FieldKind::Keyword;
  if (distance == 0 && compares) {
    return FieldClause(
      scope, field,
      Condition{absl::StrCat(field.term, " = ", SqlLiteral(word))});
  }
  if (distance == 0) {
    return TermClause(scope, field, TermQuery(SqlLiteral(word)));
  }
  std::string prefix;
  std::string rest;
  for (size_t i = 0; i < points.size(); ++i) {
    AppendCodePoint(i < static_cast<size_t>(options.prefix) ? prefix : rest,
                    points[i]);
  }
  const auto name = field.term;
  const auto index = TextRelation(scope.index);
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
    return MatchNone();
  }
  if (compares) {
    return FieldClause(
      scope, field,
      Condition{
        absl::StrCat(field.term, " IN (",
                     absl::StrJoin(*terms, ", ",
                                   [](std::string* out, const auto& row) {
                                     absl::StrAppend(out, SqlLiteral(row[0]));
                                   }),
                     ")")});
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
    return FuzzyClause(scope, field, NormalizedTerm(field, text), options);
  }
  std::vector<Clause> words;
  for (const auto& word : Analyze(scope, field.search_dictionary, text)) {
    words.push_back(FuzzyClause(scope, field, word, options));
  }
  return conjunction && !words.empty()
           ? AllOf(scope, std::move(words))
           : AnyOf(scope, std::move(words), 1, /*best=*/false);
}

template<typename F>
Field ReadFieldClause(JsonValue value, std::string_view what,
                      std::string_view shorthand, const Scope& scope,
                      double& boost, F&& read) {
  std::optional<Field> field;
  for (auto entry : Object(value, what)) {
    if (field) {
      Fail(absl::StrCat("[", what, "] supports exactly one field"));
    }
    field = FindField(scope, Key(entry));
    auto body = Value(entry);
    if (Type(body, what) != simdjson::ondemand::json_type::object) {
      read(*field, shorthand, body);
      continue;
    }
    for (auto param : Object(body, what)) {
      const auto key = Key(param);
      if (key == "boost") {
        boost = ReadBoost(Value(param), what);
      } else if (!read(*field, key, Value(param))) {
        Fail(absl::StrCat("[", what, "] parameter [", key,
                          "] is not supported yet"));
      }
    }
  }
  if (!field) {
    Fail(absl::StrCat("[", what, "] requires a field"));
  }
  RequireSearchable(*field);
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
  if (field.kind == FieldKind::Keyword) {
    auto text = NormalizedTerm(field, Text(value, field.name));
    return {.operand = ExactOperand(SqlLiteral(text)), .text = std::move(text)};
  }
  return {.operand = ReadOperand(value, field)};
}

struct MatchOptions {
  bool phrase = false;
  // The last word is the beginning of one.
  bool prefix = false;
  bool conjunction = false;
  std::optional<std::string> min_match = {};  // with a prefix
  int64_t slop = 0;
  std::optional<Fuzziness> fuzziness = {};
  FuzzyOptions fuzzy = {};

  // A parameter that match and multi_match have in common.
  bool Read(std::string_view key, JsonValue value) {
    if (key == "operator") {
      conjunction = IsConjunction(value);
    } else if (key == "fuzziness") {
      fuzziness = ParseFuzziness(Text(value, key));
    } else if (key == "fuzzy_transpositions") {
      fuzzy.transpositions = Bool(value, key);
    } else {
      return fuzzy.Read(key, value);
    }
    return true;
  }
};

void RequirePhrasePrefix(const Field& field) {
  if (field.kind != FieldKind::Text && field.kind != FieldKind::Unmapped) {
    Fail(absl::StrCat("failed to create query: Can only use phrase prefix "
                      "queries on text fields - not on [",
                      field.name, "] which is of type [",
                      field.name == "_id" ? field.name : field.type, "]"),
         "query_shard_exception");
  }
}

// The words of a phrase whose last one is the beginning of a word: as in
// Elasticsearch, of the first ones that the index has.
Clause PhrasePrefixClause(const Scope& scope, const Field& field,
                          std::string_view text, const MatchOptions& options) {
  RequirePhrasePrefix(field);
  if (field.kind == FieldKind::Unmapped) {
    return MatchNone();
  }
  auto words = Analyze(scope, field.quote_dictionary, text);
  if (words.empty()) {
    return MatchNone();
  }
  if (words.size() > 1) {
    RequirePositions(field);
    if (options.slop != 0) {
      Fail("[slop] with the beginning of a word is not supported yet");
    }
  }
  RequireDictionary(field, "a phrase prefix");
  const auto* const terms = Lookup(
    scope,
    absl::StrCat("SELECT term FROM (SELECT unnest(ts_dict_agg(", field.term,
                 ")) AS term FROM ", TextRelation(scope.index),
                 ") WHERE term @@ ts_starts_with(", SqlLiteral(words.back()),
                 ") ORDER BY term LIMIT ", options.fuzzy.expansions));
  if (terms == nullptr || terms->empty()) {
    return MatchNone();
  }
  words.pop_back();
  if (words.empty()) {
    return TermClause(
      scope, field,
      absl::StrJoin(*terms, ", ", [](std::string* out, const auto& row) {
        absl::StrAppend(out, TermQuery(SqlLiteral(row[0])));
      }));
  }
  const auto phrase =
    WordsQuery(scope, field, words, TextMatch::Phrase, /*slop=*/0);
  if (!phrase) {
    return MatchNone();
  }
  const auto last =
    absl::StrJoin(*terms, "|", [](std::string* out, const auto& row) {
      absl::StrAppend(out, re2::RE2::QuoteMeta(row[0]));
    });
  auto condition = Condition::Cat(
    "(",
    MatchSql(
      scope, field,
      absl::StrCat("(", phrase->sql, " ## ts_regexp(", SqlLiteral(last), "))")),
    ")");
  AddBoost(scope, field, condition);
  return TermsClause(scope, field, std::move(condition), IndexScore::Varying);
}

// The words of a text field, the last one as the beginning of a word.
std::vector<Clause> PrefixClauses(const Scope& scope, const Field& field,
                                  std::string_view text,
                                  const FuzzyOptions* fuzzy) {
  auto words = Analyze(scope, field.search_dictionary, text);
  std::vector<Clause> out;
  if (words.empty()) {
    return out;
  }
  const auto prefix = std::move(words.back());
  words.pop_back();
  for (const auto& word : words) {
    out.push_back(fuzzy
                    ? FuzzyClause(scope, field, word, *fuzzy)
                    : TermClause(scope, field, TermQuery(SqlLiteral(word))));
  }
  out.push_back(LikeClause(scope, field, prefix, /*wildcard=*/false));
  return out;
}

Clause BoolPrefixClause(const Scope& scope, const Field& field,
                        std::string_view text, const MatchOptions& options) {
  if (field.kind == FieldKind::Keyword && field.name != "_id") {
    return LikeClause(scope, field, NormalizedTerm(field, text),
                      /*wildcard=*/false);
  }
  if (field.kind != FieldKind::Text) {
    return EqualityClause(scope, field, TextOperand(text, field));
  }
  auto fuzzy = options.fuzzy;
  fuzzy.fuzziness = options.fuzziness.value_or(Fuzziness{});
  auto clauses =
    PrefixClauses(scope, field, text, options.fuzziness ? &fuzzy : nullptr);
  if (options.conjunction && !clauses.empty()) {
    return AllOf(scope, std::move(clauses));
  }
  const auto count = static_cast<int64_t>(clauses.size());
  const auto min_match =
    options.min_match ? MinShouldMatch(*options.min_match, count) : 1;
  return AnyOf(scope, std::move(clauses), std::max<int64_t>(min_match, 1),
               /*best=*/false);
}

Clause MatchOnField(const Scope& scope, const Field& field, const Needle& query,
                    const MatchOptions& options) {
  if (options.prefix) {
    return options.phrase
             ? PhrasePrefixClause(scope, field, query.text, options)
             : BoolPrefixClause(scope, field, query.text, options);
  }
  if (options.fuzziness && field.kind != FieldKind::Unmapped) {
    auto fuzzy = options.fuzzy;
    fuzzy.fuzziness = *options.fuzziness;
    return FuzzyTextClause(scope, field, query.text, fuzzy,
                           options.conjunction);
  }
  return field.kind == FieldKind::Text
           ? TextClause(scope, field, query.text,
                        options.phrase        ? TextMatch::Phrase
                        : options.conjunction ? TextMatch::All
                                              : TextMatch::Any,
                        options.slop)
           : EqualityClause(scope, field, query.operand);
}

// {"match": {"field": "text"}} or {"field": {"query": "...", "operator":
// "and"|"or"}}, and the clauses that take the same: match_phrase,
// match_phrase_prefix and match_bool_prefix.
Clause TranslateMatch(JsonValue value, const Scope& scope,
                      std::string_view what) {
  std::optional<Needle> query;
  MatchOptions options{
    .phrase = what.starts_with("match_phrase"),
    .prefix = what.ends_with("_prefix"),
  };
  double boost = 1;
  const auto field = ReadFieldClause(
    value, what, "query", scope, boost,
    [&](const Field& field, std::string_view key, JsonValue param) {
      if (key == "query") {
        if (options.phrase && options.prefix) {
          RequirePhrasePrefix(field);
        }
        query = options.prefix ? Needle{.text = Text(param, key)}
                               : ReadNeedle(param, field);
      } else if (key == "slop" && options.phrase) {
        options.slop = CheckedSlop(Int(param, key));
      } else if (key == "minimum_should_match" && options.prefix &&
                 !options.phrase) {
        options.min_match = Text(param, key);
      } else if (options.phrase) {
        return key == "max_expansions" && options.prefix &&
               options.fuzzy.Read(key, param);
      } else {
        return options.Read(key, param);
      }
      return true;
    });
  if (!query) {
    Fail(absl::StrCat("[", what, "] requires a query"));
  }
  return MatchOnField(scope.Boosted(boost), field, *query, options);
}

Clause TranslateFuzzy(JsonValue value, const Scope& scope) {
  std::optional<std::string> word;
  double boost = 1;
  FuzzyOptions options;
  const auto field =
    ReadFieldClause(value, "fuzzy", "value", scope, boost,
                    [&](const Field&, std::string_view key, JsonValue param) {
                      if (key == "value") {
                        word = Text(param, "fuzzy");
                      } else if (key == "fuzziness") {
                        options.fuzziness = ReadEdits(Text(param, key));
                      } else if (key == "transpositions") {
                        options.transpositions = Bool(param, key);
                      } else {
                        return options.Read(key, param);
                      }
                      return true;
                    });
  if (!word) {
    Fail("[fuzzy] requires a value");
  }
  if (field.kind == FieldKind::Unmapped) {
    return MatchNone();
  }
  RequireTerms(scope, field, "fuzzy", "keyword and text");
  return FuzzyClause(scope.Boosted(boost), field, ExactTerm(field, *word),
                     options);
}

Clause TranslateTerm(JsonValue value, const Scope& scope) {
  std::optional<Needle> term;
  double boost = 1;
  const auto field = ReadFieldClause(
    value, "term", "value", scope, boost,
    [&](const Field& field, std::string_view key, JsonValue param) {
      if (key == "value") {
        term = ReadNeedle(param, field);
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
  auto condition = Condition::Cat(
    "(",
    MatchSql(within, field,
             absl::StrCat("ts_any(ts_tokenize([", SqlLiteral(term->text),
                          "], 'keyword'))")),
    ")");
  AddBoost(within, field, condition);
  return TermsClause(within, field, std::move(condition), IndexScore::Varying);
}

// A condition that only the index can evaluate and that scores its boost.
Clause MatchClause(const Scope& scope, const Field& field, std::string sql) {
  auto out = FieldClause(scope, field, Condition{std::move(sql)});
  out.uses_match = true;
  return out;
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
    const bool checks = ComparesColumn(field);
    options.push_back(absl::StrCat(
      checks ? field.column : field.term, " IN (", absl::StrJoin(exact, ", "),
      ")", checks ? absl::StrCat(" AND ", field.term, " IS NOT NULL") : ""));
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
    field = FindField(scope, key);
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
    return MatchNone();
  }
  RequireSearchable(*field);
  std::erase_if(terms, [&](Operand& term) {
    if (FitsInteger(*field, term)) {
      return false;
    }
    if (double value = 0;
        absl::SimpleAtod(term.first, &value) && value == std::trunc(value)) {
      RequireValue(term);
    }
    return true;
  });
  if (terms.empty()) {
    return MatchNone();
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
    return FieldClause(within, *field, Condition{AnyValue(*field, terms)});
  }
  const auto list =
    absl::StrJoin(terms, ", ", [](std::string* out, const Operand& term) {
      absl::StrAppend(out, term.first);
    });
  return MatchClause(
    within, *field,
    absl::StrCat(
      "(",
      MatchSql(within, *field,
               absl::StrCat("ts_any(ts_tokenize([", list, "], 'keyword'))")),
      ")"));
}

Clause ExistsClause(const Scope& scope, std::string_view name) {
  if (name == "_id" || name == "_index") {
    return MatchAll(scope);
  }

  if (name.front() == '_' || absl::StrContains(name, '*')) {
    Fail(absl::StrCat("[exists] on [", name, "] is not supported yet"));
  }
  const auto field = FindField(scope.fields, name);
  if (field.kind == FieldKind::Unmapped || field.kind == FieldKind::Binary ||
      !field.searchable) {
    return MatchNone();
  }
  if (IsConstant(field)) {
    return ConstantClause(scope, field, true);
  }
  return ColumnClause(
    scope, Condition::Cat("(", field.term, " IS NOT NULL)", ColumnScan()),
    field.indexed);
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
    return MatchNone();
  }
  return ColumnClause(
    scope.Boosted(boost),
    Condition{absl::StrCat("\"_id\" IN (", absl::StrJoin(ids, ", "), ")")});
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

Clause RegexpClause(const Scope& scope, const Field& field,
                    std::string_view regexp) {
  if (IsConstant(field)) {
    return ConstantClause(scope, field,
                          re2::RE2::FullMatch(field.constant, regexp));
  }
  const auto literal = SqlLiteral(regexp);
  if (field.indexed &&
      (scope.marks == nullptr || field.kind == FieldKind::Text)) {
    return MatchClause(
      scope, field,
      MatchSql(scope, field, absl::StrCat("ts_regexp(", literal, ")")));
  }
  return FieldClause(
    scope, field,
    Condition::Cat("regexp_full_match(", field.term, ", ", literal, ")"));
}

Clause TranslateRegexp(JsonValue value, const Scope& scope) {
  std::optional<std::string> pattern;
  uint8_t flags = kRegexpAll;
  bool any_case = false;
  double boost = 1;
  const auto field =
    ReadFieldClause(value, "regexp", "value", scope, boost,
                    [&](const Field&, std::string_view key, JsonValue param) {
                      if (key == "value") {
                        pattern = Text(param, "regexp");
                      } else if (key == "flags") {
                        flags = ParseRegexpFlags(String(param, "flags"));
                      } else if (key == "case_insensitive") {
                        any_case = Bool(param, key);
                      } else {
                        return false;
                      }
                      return true;
                    });
  if (!pattern) {
    Fail("[regexp] requires a value");
  }
  if (field.kind == FieldKind::Unmapped) {
    return MatchNone();
  }
  RequireTerms(scope, field, "regexp", "keyword and text");
  return RegexpClause(scope.Boosted(boost), field,
                      RegexpToRe2(ExactTerm(field, *pattern), flags, any_case));
}

Clause LikeClause(const Scope& scope, const Field& field,
                  std::string_view pattern, bool wildcard) {
  if (IsConstant(field)) {
    return RegexpClause(
      scope, field,
      absl::StrCat("(?s)", ConvertPattern(pattern, wildcard, kKeywordRegexp)));
  }
  if (field.kind == FieldKind::Keyword &&
      pattern.find_first_not_of('*') == std::string_view::npos &&
      (wildcard || pattern.empty())) {
    return ExistsClause(scope, field.name);
  }
  const auto name = field.term;
  const auto literal = SqlLiteral(
    wildcard ? ConvertPattern(pattern, wildcard, kLike) : std::string{pattern});
  if (field.kind == FieldKind::Text) {
    return MatchClause(
      scope, field,
      MatchSql(
        scope, field,
        absl::StrCat(wildcard ? "ts_like(" : "ts_starts_with(", literal, ")")));
  }
  // A pattern that starts with a wildcard has to test every value, of which the
  // index has fewer than the column.
  auto condition =
    wildcard ? Condition::Cat("(", name, " LIKE ", literal, ")")
             : Condition::Cat("(starts_with(", name, ", ", literal, "))");
  if (!wildcard || !pattern.starts_with('*')) {
    condition.Append(ColumnScan());
  }
  return FieldClause(scope, field, std::move(condition));
}

Clause TranslatePattern(JsonValue value, const Scope& scope, bool wildcard) {
  const std::string_view what = wildcard ? "wildcard" : "prefix";
  std::optional<std::string> pattern;
  bool any_case = false;
  double boost = 1;
  const auto field =
    ReadFieldClause(value, what, "value", scope, boost,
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
    return MatchNone();
  }
  RequireTerms(scope, field, what, "keyword, text and wildcard");
  const auto within = scope.Boosted(boost);
  *pattern = ExactTerm(field, *pattern);
  if (any_case) {
    const auto regexp = ConvertPattern(
      *pattern, wildcard,
      field.kind == FieldKind::Text ? kTextRegexp : kKeywordRegexp);
    return RegexpClause(within, field, absl::StrCat("(?is)", regexp));
  }
  return LikeClause(within, field, *pattern, wildcard);
}

Condition WithOptional(const Clause& clause) {
  return clause.optional.MatchesAll()
           ? clause.condition
           : Condition::Cat("(", clause.condition, ") AND ", clause.optional);
}

std::vector<Condition> Conditions(std::span<const Clause> clauses) {
  std::vector<Condition> out;
  out.reserve(clauses.size());
  for (const auto& clause : clauses) {
    out.push_back(clause.condition);
  }
  return out;
}

void HideScore(Clause& clause) {
  if (clause.indexed && !clause.condition.MatchesAll()) {
    clause.condition = clause.condition.Hidden();
  }
}

// The clause with all of its score inside the index.
Condition ScoredCondition(const Clause& clause) {
  const auto add = [&](Condition condition, std::string_view what) {
    if (clause.score.constant != 0) {
      condition.Append(ScoringSql(absl::StrCat(
        what, "::score('constant(", NumberSql(clause.score.constant), ")')")));
    }
    return condition;
  };
  if (clause.Ranks()) {
    auto condition = WithOptional(clause);
    return clause.score.constant == 0
             ? condition
             : add(Condition::Cat("(", condition, ")"), " AND TRUE");
  }
  return clause.condition.MatchesAll()
           ? Condition::Cat(clause.condition,
                            ScoringSql(absl::StrCat(
                              "::score('constant(",
                              NumberSql(clause.score.constant), ")')")))
           : add(clause.condition.Hidden(), " AND TRUE");
}

// An OR that the index answers and scores.
Condition JoinIndexed(const Scope& scope, std::span<const Clause> clauses,
                      int64_t min_match, bool best) {
  const bool max = best && scope.Scored();
  std::vector<Condition> parts;
  for (const auto& clause : clauses) {
    auto part = scope.Scored() ? ScoredCondition(clause) : clause.condition;
    if (clause.open_or && (min_match > 1 || max)) {
      part = Condition::Cat("(", part, ")");
      if (min_match > 1) {
        part.Append("::merge('default')");
      } else {
        part.Append(ScoringSql("::merge('default')"));
      }
    }
    parts.push_back(std::move(part));
  }
  auto out = Condition::Cat("(", Condition::Any(parts), ")");
  // The planner drops a branch that repeats another one, and its score.
  absl::c_sort(parts);
  const bool repeats =
    scope.Scored() && absl::c_adjacent_find(parts) != parts.end();
  if (max && parts.front() != parts.back()) {
    out.Append(ScoringSql("::merge('max')"));
  } else if (min_match > 1) {
    out.Append(absl::StrCat("::min_match(", min_match, ")"));
  } else if (repeats && !max) {
    out.Append(ScoringSql("::min_match(1)"));
  }
  return out;
}

// An OR that scores the best of its options and a part of the others: the sum
// and the maximum, each with its share.
Condition JoinTied(const Scope& scope, std::span<const Clause> clauses,
                   double tie) {
  const auto share = [&](bool best, double factor) {
    auto out = JoinIndexed(scope, clauses, 1, best);
    out.Append(ScoringSql(absl::StrCat("::boost(", NumberSql(factor), ")")));
    return out;
  };
  return Condition::Cat("(", share(false, tie),
                        Condition::Cat(" AND ", share(true, 1 - tie)), ")");
}

Condition ColumnCondition(const Scope& scope, const Clause& clause) {
  auto out = clause.condition.Without(Condition::Use::Score);
  return clause.uses_match ? InText(scope.index, out) : out;
}

// The score of the clause on its own, 0 for a document it does not match.
std::string OwnScore(const Scope& scope, const Clause& clause) {
  const auto score = ScoreSql(clause.score);
  if (!clause.Ranks()) {
    return clause.condition.MatchesAll()
             ? score
             : absl::StrCat(
                 "CASE WHEN ",
                 ColumnCondition(scope, clause).Sql(Condition::Use::Filter),
                 " THEN ", score, " ELSE 0 END");
  }
  return absl::StrCat(
    "coalesce((SELECT \"s\" FROM (SELECT \"_id\" AS \"i\", ",
    clause.index_score == IndexScore::Read ? "" : "BM25(t.tableoid) + ", score,
    " AS \"s\" FROM ", TextRelation(scope.index), " AS t WHERE ",
    WithOptional(clause).Sql(Condition::Use::Score),
    ") WHERE \"i\" = \"_id\"), 0)");
}

void AddTerms(const Clause& from, Clause& to) {
  if (!from.terms) {
    to.terms.reset();
  } else if (to.terms) {
    absl::c_copy(*from.terms, std::back_inserter(*to.terms));
  }
}

// Has the clause score by itself if its score reads that of the index, which is
// about to have more in it.
void SeparateScore(const Scope& scope, Clause& clause) {
  if (clause.index_score != IndexScore::Read) {
    return;
  }
  clause.score = {.varying = OwnScore(scope, clause)};
  clause.index_score = IndexScore::None;
  clause.optional = {};
  HideScore(clause);
}

// Adds what the clauses score where they match, without requiring any of them.
void AddOptional(const Scope& scope, std::span<const Clause> clauses,
                 Clause& out) {
  std::vector<Clause> indexed;
  for (const auto& clause : clauses) {
    if (!clause.Ranks() && clause.score.constant == 0 &&
        clause.score.varying.empty()) {
      continue;
    }
    AddTerms(clause, out);
    if (clause.condition.MatchesAll() && !clause.Ranks() &&
        clause.score.varying.empty()) {
      out.score.constant += clause.score.constant;
    } else if (clause.indexed && clause.score.varying.empty()) {
      indexed.push_back(clause);
    } else {
      AddTerm(out.score.varying, OwnScore(scope, clause));
    }
  }
  if (!indexed.empty()) {
    SeparateScore(scope, out);
    const std::vector<Condition> options{
      JoinIndexed(scope, indexed, 1, /*best=*/false), {}};
    out.optional = Condition::Cat("(", Condition::Any(options), ")");
    out.index_score = IndexScore::Varying;
  }
}

Clause AllOf(const Scope& scope, std::vector<Clause> clauses) {
  if (clauses.size() == 1) {
    return std::move(clauses.front());
  }
  Clause out{.indexed = true};
  const bool several = absl::c_count_if(clauses, &Clause::Ranks) > 1;
  for (auto& clause : clauses) {
    if (clause.condition.MatchesNone()) {
      return MatchNone();
    }
    if (several) {
      SeparateScore(scope, clause);
    }
    out.uses_match |= clause.uses_match;
    out.indexed &= clause.indexed;
    out.index_score = std::max(out.index_score, clause.index_score);
    out.score.constant += clause.score.constant;
    AddTerms(clause, out);
    if (!clause.score.varying.empty()) {
      AddTerm(out.score.varying, clause.score.varying);
    }
    if (!clause.optional.MatchesAll()) {
      out.optional = out.optional.MatchesAll()
                       ? std::move(clause.optional)
                       : Condition::Cat(out.optional, " AND ", clause.optional);
    }
  }
  std::erase_if(clauses, [](const Clause& clause) {
    return clause.condition.MatchesAll();
  });
  if (clauses.size() == 1) {
    if (out.Ranks() && !clauses.front().Ranks()) {
      HideScore(clauses.front());
    }
    out.condition = std::move(clauses.front().condition);
    return out;
  }
  if (scope.scoring != Scoring::None && !(out.indexed && !out.Ranks())) {
    for (auto& clause : clauses) {
      if (!clause.Ranks()) {
        HideScore(clause);
      }
    }
  }
  out.condition = Condition::All(Conditions(clauses));
  return out;
}

// At least min_match of the clauses. best = the score is that of the best one,
// otherwise the sum. tie = how much of the score of the others counts too.
Clause AnyOf(const Scope& scope, std::vector<Clause> clauses, int64_t min_match,
             bool best, double tie) {
  best &= tie != 1;
  std::erase_if(clauses, [](const Clause& clause) {
    return clause.condition.MatchesNone();
  });
  const auto count = static_cast<int64_t>(clauses.size());
  if (min_match > count) {
    return MatchNone();
  }
  if (min_match == count && (!best || count == 1)) {
    return AllOf(scope, std::move(clauses));
  }
  const auto matches_all = [](const Clause& clause) {
    return clause.condition.MatchesAll() && !clause.Ranks() &&
           clause.score.varying.empty();
  };
  if (min_match == 1 && !best && absl::c_any_of(clauses, matches_all)) {
    Clause out{.indexed = true};
    AddOptional(scope, clauses, out);
    return out;
  }
  if (absl::c_all_of(clauses, [](const Clause& clause) {
        return clause.indexed && clause.score.varying.empty();
      })) {
    const bool ties = best && tie != 0 && scope.Scored();
    Clause out{
      .condition = ties ? JoinTied(scope, clauses, tie)
                        : JoinIndexed(scope, clauses, min_match, best),
      .uses_match =
        min_match > 1 || absl::c_any_of(clauses, &Clause::uses_match),
      .indexed = true,
      .index_score = scope.Scored() ? IndexScore::Varying : IndexScore::None,
      .open_or = min_match == 1 && !ties,
    };
    if (best) {
      out.terms.reset();
    } else {
      absl::c_for_each(clauses,
                       [&](const Clause& clause) { AddTerms(clause, out); });
    }
    // The index has no NOT of such a group.
    if (scope.negated && min_match > 1) {
      return {.condition = InText(scope.index, out.condition)};
    }
    return out;
  }
  Clause out;
  if (min_match == 1 && absl::c_any_of(clauses, [](const Clause& clause) {
        return clause.condition.MatchesAll();
      })) {
    out.indexed = true;
  } else if (min_match == 1) {
    // The planner takes an OR over the index as a whole or not at all.
    std::vector<Condition> texts;
    std::vector<Condition> options;
    for (const auto& clause : clauses) {
      if (clause.uses_match && clause.indexed) {
        texts.push_back(clause.condition);
      } else {
        options.push_back(ColumnCondition(scope, clause));
      }
    }
    if (!texts.empty()) {
      options.push_back(InText(scope.index, Condition::Any(texts)));
    }
    out.condition = Condition::Any(options).OnColumns();
  } else {
    std::string_view separator = "(coalesce((";
    for (const auto& clause : clauses) {
      out.condition.Append(separator);
      out.condition.Append(ColumnCondition(scope, clause));
      separator = ")::INT, 0) + coalesce((";
    }
    out.condition.Append(absl::StrCat(")::INT, 0)) >= ", min_match));
  }
  if (!scope.Scored()) {
    return out;
  }
  if (!best) {
    AddOptional(scope, clauses, out);
    return out;
  }
  std::vector<std::string> scores;
  for (const auto& clause : clauses) {
    scores.push_back(OwnScore(scope, clause));
  }
  out.score.varying =
    absl::StrCat("greatest(", absl::StrJoin(scores, ", "), ")");
  if (tie != 0) {
    out.score.varying =
      absl::StrCat("(", out.score.varying, " * ", NumberSql(1 - tie), " + (",
                   absl::StrJoin(scores, " + "), ") * ", NumberSql(tie), ")");
  }
  return out;
}

double ReadTie(JsonValue value) {
  const auto tie = ReadDouble(Text(value, "tie_breaker"));
  if (!tie || !(*tie >= 0 && *tie <= 1)) {
    Fail("tieBreakerMultiplier must be in [0, 1]");
  }
  return *tie;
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

struct MultiMatchType {
  std::string_view name;
  bool phrase;
  bool prefix;
  double tie;
};

const MultiMatchType& ReadMultiMatchType(std::string_view name) {
  static constexpr MultiMatchType kTypes[] = {
    {"best_fields", false, false, 0}, {"most_fields", false, false, 1},
    {"phrase", true, false, 0},       {"phrase_prefix", true, true, 0},
    {"bool_prefix", false, true, 1},
  };
  const auto* const type = absl::c_find_if(
    kTypes, [&](const auto& each) { return each.name == name; });
  if (type == std::end(kTypes)) {
    Fail(absl::StrCat("[multi_match] type [", name, "] is not supported yet"));
  }
  return *type;
}

Clause TranslateMultiMatch(JsonValue value, const Scope& scope) {
  std::optional<std::string> query;
  std::vector<MatchField> fields;
  const auto* type = &ReadMultiMatchType("best_fields");
  std::optional<double> tie;
  MatchOptions options;
  double boost = 1;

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
      type = &ReadMultiMatchType(String(body, "multi_match.type"));
    } else if (key == "tie_breaker") {
      tie = ReadTie(body);
    } else if (key == "slop") {
      options.slop = CheckedSlop(Int(body, key));
    } else if (key == "boost") {
      boost = ReadBoost(body, "multi_match");
    } else if (!options.Read(key, body)) {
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
  options.phrase = type->phrase;
  options.prefix = type->prefix;
  const auto refuse = [&](std::string_view what) {
    Fail(absl::StrCat("[", what, "] not allowed for type [", type->name, "]"),
         "parsing_exception");
  };
  if (options.fuzziness && options.phrase) {
    refuse("fuzziness");
  }
  if (options.slop != 0 && options.prefix && !options.phrase) {
    refuse("slop");
  }

  std::vector<Clause> clauses;
  for (const auto& [name, factor] : fields) {
    const auto field = FindField(scope, name);
    if (field.kind == FieldKind::Unmapped) {
      continue;
    }
    RequireSearchable(field);
    const bool as_text = field.kind == FieldKind::Text || options.prefix ||
                         options.fuzziness.has_value();
    clauses.push_back(
      MatchOnField(scope.Boosted(boost * factor), field,
                   {.operand = as_text ? Operand{} : TextOperand(*query, field),
                    .text = *query},
                   options));
  }
  return AnyOf(scope, std::move(clauses), 1, /*best=*/true,
               tie.value_or(type->tie));
}

std::unique_ptr<duckdb::datetime::TimeZone> ReadTimeZone(JsonValue value) {
  auto zone = connector::ReadEsTimeZone(String(value, "time_zone"));
  if (!zone) {
    Fail(zone.error());
  }
  return *std::move(zone);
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
  RequireSearchable(field);
  if (field.kind == FieldKind::Text) {
    const auto term = [&](const std::optional<Bound>& bound) {
      return bound ? SqlLiteral(bound->value.text) : "NULL";
    };
    const auto flag = [](const std::optional<Bound>& bound) {
      return bound && bound->inclusive ? "true" : "false";
    };
    return MatchClause(
      scope, field,
      MatchSql(
        scope, field,
        absl::StrCat("ts_between(", term(low), ", ", term(high), ", ",
                     flag(low), ", ", flag(high), ")::tokenize('keyword')")));
  }
  if (IsConstant(field)) {
    const auto order = [&](const Bound& bound) {
      return field.constant.compare(bound.value.text);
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
      return MatchNone();
    }
    return FieldClause(scope, field,
                       Condition{connector::EsIpRangeSql(field.term, range)});
  }
  const auto& name = field.term;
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
  return FieldClause(scope, field, Condition{absl::StrJoin(bounds, " AND ")});
}

// {"range": {"field": {"gte": x, "lt": y, ...}}}. The last bound of a side
// counts, null leaves the side open, and an open range finds every value.
Clause TranslateRange(JsonValue value, const Scope& scope) {
  std::optional<Bound> low;
  std::optional<Bound> high;
  double boost = 1;
  std::optional<Field> field;
  std::string format;
  std::unique_ptr<duckdb::datetime::TimeZone> zone;
  for (auto entry : Object(value, "range")) {
    const auto name = Key(entry);
    if (field) {
      Fail(
        absl::StrCat("[range] query doesn't support multiple fields, found [",
                     field->name, "] and [", name, "]"),
        "parsing_exception");
    }
    field = FindField(scope, name);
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
      } else if (key == "time_zone") {
        zone = ReadTimeZone(Value(param));
        field->dates.zone = zone.get();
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
      if (key == "format" || key == "time_zone") {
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
  const auto distance = ReadDouble(number);
  if (!distance) {
    Fail(absl::StrCat("For input string: \"", number, "\""),
         "number_format_exception");
  }
  if (*distance <= 0) {
    Fail("distance must be greater than zero");
  }
  if (!std::isfinite(*distance * unit)) {
    Fail(absl::StrCat("radiusMeters: '", number, "' is invalid"),
         "query_shard_exception");
  }
  return *distance * unit;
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
      return MatchNone();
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
  clauses.push_back(
    FieldClause(scope, field, Condition{std::move(found.ranges)}));
  if (!found.exact.empty()) {
    clauses.push_back({.condition = Condition{std::move(found.exact)}});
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
      const auto degrees = ReadDouble(Text(given, key));
      if (!degrees) {
        fail("[", key, "] must be a number");
      }
      set(key == "top"      ? box.top
          : key == "left"   ? box.left
          : key == "bottom" ? box.bottom
                            : box.right,
          *degrees);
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
    if (!degrees || !std::isfinite(*degrees)) {
      Fail(absl::StrCat(what, " is invalid: ",
                        !degrees || std::isnan(*degrees) ? "NaN"
                        : *degrees < 0                   ? "-Infinity"
                                                         : "Infinity"));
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

// The documents of any of the queries, which score as the best of them does.
Clause TranslateDisMax(JsonValue value, const Scope& outer) {
  auto params = Object(value, "dis_max");
  const auto scope = outer.Boosted(ScanBoost(params, "dis_max"));
  std::vector<Clause> queries;
  double tie = 0;
  for (auto param : params) {
    const auto key = Key(param);
    if (key == "queries") {
      queries = TranslateGroup(Value(param), scope, key);
    } else if (key == "tie_breaker") {
      tie = ReadTie(Value(param));
    } else if (key != "boost") {
      Fail(absl::StrCat("[dis_max] query does not support [", key, "]"),
           "parsing_exception");
    }
  }
  if (queries.empty()) {
    Fail("[dis_max] requires 'queries' field with at least one clause",
         "parsing_exception");
  }
  return AnyOf(scope, std::move(queries), 1, /*best=*/true, tie);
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
  if (scope.Scored() && !filter->condition.MatchesNone()) {
    filter->score.constant = CheckedBoost(scope.boost * boost);
    filter->terms.reset();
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
  out.marks = nullptr;
  return out;
}

// clause comes from the negated scope.
Clause Negate(const Scope& scope, const Clause& clause) {
  if (clause.condition.MatchesNone()) {
    return {.indexed = clause.indexed};
  }
  if (clause.condition.MatchesAll()) {
    return MatchNone();
  }
  return {
    .condition = Condition::Cat("NOT (",
                                clause.indexed
                                  ? clause.condition
                                  : ColumnCondition(scope, clause).OnColumns(),
                                ")"),
    .uses_match = clause.uses_match && clause.indexed,
    .indexed = clause.indexed,
  };
}

Clause BoolClause(const Scope& scope, BoolClauses clauses) {
  auto& [required, should, requires_match, min_match] = clauses;
  if (required.empty() && should.empty()) {
    return MatchAll(scope);
  }
  auto min_should =
    min_match ? MinShouldMatch(*min_match, static_cast<int64_t>(should.size()))
              : 0;
  if (!requires_match && !should.empty()) {
    min_should = std::max<int64_t>(min_should, 1);
  }
  Clause optional{.indexed = true};
  if (min_should > 0) {
    required.push_back(AnyOf(scope, std::move(should), min_should, false));
  } else if (scope.Scored()) {
    AddOptional(scope, should, optional);
    required.push_back(std::move(optional));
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
      if (key == "filter" && scope.Scored()) {
        within.scoring = Scoring::Hidden;
      }
      auto group = TranslateGroup(Value(entry), within, key);
      clauses.requires_match |= !group.empty();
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
      return MatchNone();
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
      _slop = CheckedSlop(Int(value, key));
    } else if (key == "allow_leading_wildcard") {
      _leading_wildcard = Bool(value, key);
    } else if (key == "time_zone") {
      _zone = ReadTimeZone(value);
      _scope.dates.zone = _zone.get();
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
    Targets out;
    if (_default_field || _names.empty()) {
      out =
        Resolve(_default_field ? std::string_view{*_default_field} : "*", 1);
    }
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
    for (const auto& [field, boost] : out) {
      RequireSearchable(field);
    }
    return out;
  }

  // The mapped fields a name or a pattern stands for.
  Targets Resolve(std::string_view name, double boost) const {
    Targets out;
    if (!absl::StrContains(name, '*')) {
      auto field = FindField(_scope, name);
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
        if (auto field = FindField(_scope, mapped); field.searchable) {
          out.emplace_back(std::move(field), boost);
        }
      }
    }
    absl::c_sort(out, [](const auto& lhs, const auto& rhs) {
      return lhs.first.name < rhs.first.name;
    });
    return out;
  }

  Targets TargetsOf(const std::optional<std::string>& field) const {
    if (field) {
      auto out = Resolve(*field, 1);
      std::erase_if(
        out, [](const auto& target) { return !target.first.searchable; });
      return out;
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
    auto words = Analyze(_scope, targets.front().first.search_dictionary, text);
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
      return MatchAll(scope);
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
               ? MatchNone()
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
    // Elasticsearch leaves the time zone out of the other equalities.
    const bool zoned =
      query.kind == Kind::Range ||
      (query.kind == Kind::Text &&
       (query.field ||
        (_default_field && !absl::StrContains(*_default_field, '*'))));
    std::vector<Clause> options;
    for (auto& [field, boost] : TargetsOf(query.field)) {
      if (!zoned) {
        field.dates.zone = nullptr;
      }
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
                 : MatchNone();
      case Kind::Phrase:
        if (text) {
          return TextClause(scope, field, query.text, TextMatch::Phrase,
                            CheckedSlop(query.slop.value_or(_slop)));
        }
        return Accepts(field, query.text)
                 ? EqualityClause(scope, field, TextOperand(query.text, field))
                 : MatchNone();
      case Kind::Prefix:
        // The terms of a boolean field are T and F.
        if (field.kind == FieldKind::Boolean && _simple && _analyzes_patterns &&
            (query.text == "T" || query.text == "F")) {
          return FieldClause(
            scope, field,
            Condition{
              EqualitySql(field, query.text == "T" ? "'true'" : "'false'")});
        }
        return HasTerms(field, "prefix", "keyword, text and wildcard")
                 ? PrefixClause(scope, field, query.text)
                 : MatchNone();
      case Kind::Wildcard:
        if (query.text == "*") {
          return ExistsClause(scope, field.name);
        }
        return HasTerms(field, "wildcard", "keyword, text and wildcard")
                 ? LikeClause(scope, field, NormalizedTerm(field, query.text),
                              /*wildcard=*/true)
                 : MatchNone();
      case Kind::Regexp:
        return HasTerms(field, "regexp", "keyword and text")
                 ? RegexpClause(
                     scope, field,
                     RegexpToRe2(ExactTerm(field, query.text), kRegexpAll,
                                 /*any_case=*/false))
                 : MatchNone();
      case Kind::Fuzzy: {
        auto options = _fuzzy;
        if (!query.fuzziness.empty()) {
          options.fuzziness = ReadEdits(query.fuzziness);
        }
        return HasTerms(field, "fuzzy", "keyword and text")
                 ? FuzzyClause(scope, field, NormalizedTerm(field, query.text),
                               options)
                 : MatchNone();
      }
      case Kind::Range:
        return RangeOf(query, scope, field);
      case Kind::MatchAll:
      case Kind::Bool:
        break;
    }
    SDB_UNREACHABLE();
  }

  Clause PrefixClause(const Scope& scope, const Field& field,
                      std::string_view text) const {
    if (field.kind != FieldKind::Text || !_analyzes_patterns) {
      return LikeClause(scope, field, NormalizedTerm(field, text),
                        /*wildcard=*/false);
    }
    auto clauses = PrefixClauses(scope, field, text, /*fuzzy=*/nullptr);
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
        return Bound{{.text = NormalizedTerm(field, *text)}, inclusive};
      }
      return Bound{{.operand = TextOperand(*text, field)}, inclusive};
    };
    if ((query.low && !Accepts(field, *query.low)) ||
        (query.high && !Accepts(field, *query.high))) {
      return MatchNone();
    }
    return RangeClause(scope, field, bound(query.low, query.includes_low),
                       bound(query.high, query.includes_high));
  }

  // Whether the field can hold the text. If not, an error unless lenient.
  bool Accepts(const Field& field, std::string_view text) const {
    switch (field.kind) {
      case FieldKind::Number:
        if (connector::ReadEsDecimal(absl::StripAsciiWhitespace(text))) {
          return true;
        }
        break;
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
        if (!Lenient()) {
          return true;
        }
        if (IsNanos(field)) {
          const auto date = QueryNanos(text, field);
          return date && connector::EsNanosProblem(date->first).empty() &&
                 connector::EsNanosProblem(date->last).empty();
        }
        return QueryDate(text, field).has_value();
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
  std::unique_ptr<duckdb::datetime::TimeZone> _zone;
  bool _simple;
  std::optional<std::string> _query;
  std::vector<MatchField> _names;
  std::optional<std::string> _default_field;
  mutable std::optional<Targets> _targets;
  std::optional<std::string> _min_match;
  std::optional<bool> _lenient;
  uint16_t _flags = kSimpleAll;
  FuzzyOptions _fuzzy;
  int64_t _slop = 0;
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
  "distance_feature",
  "geo_grid",
  "geo_polygon",
  "geo_shape",
  "has_child",
  "has_parent",
  "intervals",
  "match_none",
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
  "ext",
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
  std::optional<Clause> out;
  for (auto entry : Object(value, "query")) {
    if (out) {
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
      out = MatchAll(scope.Boosted(boost));
    } else if (key == "match" || key == "match_phrase" ||
               key == "match_phrase_prefix" || key == "match_bool_prefix") {
      out = TranslateMatch(Value(entry), scope, key);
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
    } else if (key == "dis_max") {
      out = TranslateDisMax(Value(entry), scope);
    } else if (key == "function_score") {
      out = TranslateFunctionScore(Value(entry), scope);
    } else if (key == "knn") {
      out = TranslateKnn(Value(entry), scope);
    } else if (absl::c_linear_search(kOtherQueries, key)) {
      Fail(absl::StrCat("query type [", key, "] is not supported yet"));
    } else {
      Fail(absl::StrCat("unknown query [", key, "]"), "parsing_exception");
    }
  }
  if (!out) {
    Fail("a query must have exactly one clause");
  }
  return *std::move(out);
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

// A field that no document has, of the type its sort names.
Field MissingField(std::string_view name, std::string_view type) {
  static constexpr std::pair<std::string_view, std::string_view> kTypes[] = {
    {"boolean", "BOOLEAN"},
    {"byte", "TINYINT"},
    {"date", "TIMESTAMP"},
    {"date_nanos", "TIMESTAMP_NS"},
    {"double", "DOUBLE"},
    {"float", "FLOAT"},
    {"half_float", "FLOAT"},
    {"integer", "INTEGER"},
    {"ip", "INET"},
    {"keyword", "VARCHAR"},
    {"long", "BIGINT"},
    {"short", "SMALLINT"},
    {"unsigned_long", "UBIGINT"},
    {"wildcard", "VARCHAR"},
  };
  const auto* const found = absl::c_find_if(
    kTypes, [&](const auto& each) { return each.first == type; });
  if (found == std::end(kTypes)) {
    Fail(absl::StrCat("[unmapped_type] with the type [", type,
                      "] is not supported"));
  }
  const auto sql = absl::StrCat("CAST(NULL AS ", found->second, ")");
  return {.name = name,
          .kind = KindOf(type),
          .type = found->first,
          .column = sql,
          .sql = sql};
}

std::string MetersSql(const Field& field, connector::EsPoint center) {
  return absl::StrCat(connector::kEsGeoMetersFunction, "(", field.sql, ", ",
                      connector::EsLongitudeSql(field.column), ", ",
                      DoubleSql(center.lat), ", ", DoubleSql(center.lon), ")");
}

Decay ReadDecay(const Scope& scope, std::string_view name, JsonValue value) {
  auto field = SortableField(scope.fields, name);
  const auto fail = [](auto... reason) {
    Fail(absl::StrCat("failed to create query: ", reason...),
         "query_shard_exception");
  };
  const bool geo = field.kind == FieldKind::Geo;
  const bool date = field.kind == FieldKind::Date && !IsNanos(field);
  if (field.kind == FieldKind::Unmapped) {
    Fail(absl::StrCat("unknown field [", name, "]"), "parsing_exception");
  }
  if (field.kind != FieldKind::Number && !geo && !date) {
    fail("the distance on the field [", name, "] of type [", field.type,
         "] is not supported yet");
  }
  const auto number = [&](JsonValue given, std::string_view key) {
    const auto text = Text(given, key);
    const auto parsed = ReadDouble(text);
    if (!parsed || !std::isfinite(*parsed)) {
      fail("For input string: \"", text, "\"");
    }
    return *parsed;
  };
  const auto length = [&](JsonValue given, std::string_view key) {
    if (geo) {
      return ReadMeters(Text(given, key), 1);
    }
    if (!date) {
      return number(given, key);
    }
    const auto time = ReadTime(key, Text(given, key));
    if (!time) {
      fail(time.error());
    }
    return *time;
  };
  std::string from;
  double offset = 0;
  Decay out;
  for (auto param : Object(value, name)) {
    const auto key = Key(param);
    if (key == "scale") {
      out.scale = length(Value(param), key);
    } else if (key == "offset") {
      offset = length(Value(param), key);
    } else if (key == "decay") {
      out.decay = number(Value(param), key);
    } else if (key != "origin") {
      fail("parameter [", key, "] not supported!");
    } else if (geo) {
      const auto center = ReadPoint(Value(param), key);
      CheckPoint(center);
      from = MetersSql(field, center);
    } else if (date) {
      const auto text = Text(Value(param), key);
      const auto at = WithFormat([&] {
        return connector::ReadEsQueryDate(text, field.format, scope.dates);
      });
      if (!at) {
        fail(at.error());
      }
      from = absl::StrCat(duckdb::Timestamp::GetEpochMs(at->first));
    } else {
      from = DoubleSql(number(Value(param), key));
    }
  }
  if (from.empty() && date) {
    from = absl::StrCat(scope.dates.clock->Now());
  }
  if (from.empty()) {
    fail("both [scale] and [origin] must be set for the field [", name, "].");
  }
  if (!(out.scale > 0)) {
    fail("function_score : scale must be > 0.0.");
  }
  if (!(out.decay > 0 && out.decay < 1)) {
    fail("function_score : decay must be in the range [0..1].");
  }
  if (!(offset >= 0)) {
    fail("function_score : offset must be > 0.0");
  }
  if (!geo) {
    from = absl::StrCat(date ? "epoch_ms(" : "(", field.sql, ") - ", from);
  }
  // A document without a value is at the origin.
  out.distance = absl::StrCat("greatest(abs(", from, ")::DOUBLE - ",
                              DoubleSql(offset), ", 0)");
  return out;
}

// A field as field_value_factor reads it.
std::string FactorSql(const Field& field) {
  switch (field.kind) {
    case FieldKind::Unmapped:
      return {};
    case FieldKind::Number:
      return field.sql;
    case FieldKind::Boolean:
      return absl::StrCat("(", field.sql, ")::INTEGER");
    case FieldKind::Date:
      return IsNanos(field)
               ? absl::StrCat("epoch_ns(", field.sql, ") // 1000000")
               : absl::StrCat("epoch_ms(", field.sql, ")");
    default:
      Fail(absl::StrCat("[field_value_factor] on the field [", field.name,
                        "] of type [", field.type, "] is not supported"));
  }
}

// The documents of the query, whose scores the functions change.
Clause TranslateFunctionScore(JsonValue value, const Scope& outer) {
  constexpr std::string_view kWhat = "function_score";
  auto params = Object(value, kWhat);
  const auto scope = outer.Boosted(ScanBoost(params, kWhat));
  const auto filter = [&](JsonValue given) -> std::string {
    auto unscored = scope;
    unscored.scoring = Scoring::None;
    unscored.marks = nullptr;
    const auto clause = TranslateQuery(given, unscored);
    return clause.condition.MatchesAll() ? ""
           : clause.condition.MatchesNone()
             ? "FALSE"
             : ColumnCondition(scope, clause).Sql(Condition::Use::Filter);
  };
  const auto field_sql = [&](std::string_view name, bool number) {
    const auto field = SortableField(scope.fields, name);
    return number                              ? FactorSql(field)
           : field.kind == FieldKind::Unmapped ? std::string{}
                                               : field.sql;
  };
  const auto decay = [&](std::string_view name, JsonValue given) {
    return ReadDecay(scope, name, given);
  };
  const FunctionFields fields{
    .filter = filter, .value = field_sql, .decay = decay};
  FunctionScore functions;
  auto out = MatchAll(scope);
  for (auto param : params) {
    const auto key = std::string{Key(param)};
    if (key == "query") {
      out = TranslateQuery(Value(param), scope);
    } else if (key != "boost" && !functions.Read(key, Value(param), fields)) {
      Fail(absl::StrCat("failed to parse [function_score] query. field [", key,
                        "] is not supported"),
           "parsing_exception");
    }
  }
  if (functions.Empty() || !scope.Scored() || out.condition.MatchesNone()) {
    return out;
  }
  out.terms.reset();
  if (functions.ReplacesScore()) {
    out.index_score = IndexScore::None;
    out.optional = {};
    HideScore(out);
  }
  auto score = ScoreSql(out.score);
  if (out.Ranks() && out.index_score != IndexScore::Read) {
    score = absl::StrCat("BM25(t.tableoid) + ", score);
    out.index_score = IndexScore::Read;
  }
  out.score = {.varying = functions.Sql(score)};
  return out;
}

// Documents have no fixed place here, so their order is that of the rows.
Field SortedField(const FieldTypes& fields, std::string_view name,
                  std::string_view unmapped_type) {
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
    return field.kind == FieldKind::Unmapped && !unmapped_type.empty()
             ? MissingField(name, unmapped_type)
             : field;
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

std::string_view MissingValue(const Field& field, bool lowest) {
  if (field.kind == FieldKind::Keyword || field.kind == FieldKind::Ip ||
      field.kind == FieldKind::Unmapped) {
    return "null";
  }
  if (IsNanos(field) && lowest) {
    return "0";
  }
  if (field.type == "unsigned_long") {
    return lowest ? "0" : "18446744073709551615";
  }
  if (IsWhole(field) && field.type != "long") {
    return lowest ? "-2147483648" : "2147483647";
  }
  if (field.type == "double" || field.type == "float" ||
      field.type == "half_float" || field.type == "scaled_float") {
    return lowest ? R"("-Infinity")" : R"("Infinity")";
  }
  return lowest ? "-9223372036854775808" : "9223372036854775807";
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

struct SortOptions {
  std::string order;
  std::string format = {};
  std::string unmapped_type = {};
  // What a document without a value sorts by: _last, _first or a value.
  std::string missing = "_last";
  bool missing_is_number = false;
  std::string mode = {};
};

// Picks one of the values of a field, which has one at most here.
void CheckSortMode(const Field& field, std::string_view mode) {
  if (mode.empty() || mode == "min" || mode == "max") {
    return;
  }
  if (mode != "avg" && mode != "sum" && mode != "median") {
    Fail(absl::StrCat("Unknown SortMode [", mode, "]"));
  }
  if (field.kind == FieldKind::Keyword || field.kind == FieldKind::Ip) {
    Fail("we only support AVG, MEDIAN and SUM on number based fields",
         "query_shard_exception");
  }
}

// The value as SQL that stands for a missing one; empty = it stays null.
std::string MissingSql(const Field& field, const SortOptions& options,
                       std::string_view missing) {
  const auto& text = options.missing;
  if (text == "_first" || text == "_last" || field.column == "rowid") {
    // Documents can have the value that stands for a missing one.
    return field.type == "unsigned_long"      ? std::string{missing}
           : IsNanos(field) && missing == "0" ? NanosSql(0)
                                              : std::string{};
  }
  const auto refuse = [&] {
    Fail(absl::StrCat("For input string: \"", text, "\""),
         "number_format_exception");
  };
  const auto refuse_type = [&] {
    Fail(absl::StrCat("[missing] with the value [", text,
                      "] in a sort by the field [", field.name, "] of type [",
                      field.type, "] is not supported yet"));
  };
  if (field.kind == FieldKind::Keyword) {
    return SqlLiteral(text);
  }
  if (field.kind == FieldKind::Ip || field.type == "unsigned_long") {
    refuse_type();
  }
  const auto number = ReadDouble(text);
  if (!number) {
    refuse();
  }
  if (!std::isfinite(*number)) {
    refuse_type();
  }
  if (field.type == "float" || field.type == "half_float") {
    return FloatSql(static_cast<float>(*number));
  }
  if (field.kind == FieldKind::Number && !IsWhole(field)) {
    if (field.factor != 0) {
      const auto near = ShownOperand(*number, field);
      if (near.first != near.last) {
        refuse_type();
      }
    }
    return DoubleSql(*number);
  }
  int64_t whole = 0;
  if (!absl::SimpleAtoi(text, &whole)) {
    if (!options.missing_is_number) {
      refuse();
    }
    if (std::abs(*number) >= 0x1p63) {
      refuse_type();
    }
    whole = static_cast<int64_t>(*number);
  }
  if (field.kind == FieldKind::Boolean) {
    if (whole != 0 && whole != 1) {
      refuse_type();
    }
    return whole == 1 ? "TRUE" : "FALSE";
  }
  if (IsNanos(field)) {
    if (whole < 0) {
      refuse_type();
    }
    return NanosSql(whole);
  }
  if (field.kind == FieldKind::Date) {
    const auto date = connector::EsDateFromEpochMs(whole);
    if (!date) {
      refuse_type();
    }
    return DateLiteral(date->first);
  }
  if (field.type != "long" && !std::in_range<int32_t>(whole)) {
    refuse_type();
  }
  return absl::StrCat(whole);
}

void AddSort(std::string_view name, const SortOptions& options,
             const FieldTypes& fields, SearchRequest& out) {
  const auto order = absl::AsciiStrToLower(options.order);
  if (order != "asc" && order != "desc") {
    Fail(absl::StrCat("unknown sort order [", options.order, "]"));
  }
  const auto& format = options.format;
  const bool descending = order == "desc";
  const auto field = SortedField(fields, name, options.unmapped_type);
  CheckSortMode(field, options.mode);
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
  const bool nulls_first = options.missing == "_first";
  const auto missing = MissingValue(field, descending != nulls_first);
  const auto as_missing = MissingSql(field, options, missing);
  const auto filled = [&](std::string sql) {
    return as_missing.empty()
             ? sql
             : absl::StrCat("coalesce(", sql, ", ", as_missing, ")");
  };
  auto shown = filled(ValueSql(field));
  if (field.kind == FieldKind::Boolean) {
    shown += "::INTEGER";
  }
  out.sort_fields.push_back({
    .name = std::string{name},
    .column = field.kind == FieldKind::Ip ? shown : filled(field.sql),
    .shown = std::move(shown),
    .unmapped_type = options.unmapped_type,
    .missing = missing,
    .is_score = name == "_score",
    .descending = descending,
    .nulls_first = nulls_first,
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
  auto sql = absl::StrCat("coalesce(", MetersSql(field, center), " / ",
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

SortOptions ReadSortOptions(JsonValue value, std::string_view name) {
  SortOptions out{.order = std::string{DefaultOrder(name)}};
  for (auto param : Object(value, "sort")) {
    const auto key = Key(param);
    auto given = Value(param);
    if (key == "order") {
      out.order = String(given, "sort.order");
    } else if (key == "format") {
      out.format = String(given, "sort.format");
    } else if (name == "_score") {
      Fail(absl::StrCat("[_score] unknown field [", key, "]"),
           "x_content_parse_exception");
    } else if (key == "unmapped_type") {
      out.unmapped_type = String(given, "sort.unmapped_type");
    } else if (key == "missing") {
      const auto type = Type(given, key);
      if (type != simdjson::ondemand::json_type::null) {
        out.missing_is_number = type == simdjson::ondemand::json_type::number;
        out.missing = Text(given, key);
      }
    } else if (key == "mode") {
      out.mode = absl::AsciiStrToLower(String(given, "sort.mode"));
    } else {
      Fail(absl::StrCat("[sort] parameter [", key, "] is not supported yet"));
    }
  }
  return out;
}

// "field" | {"field": "desc"} | {"field": {"order": "desc"}}
void TranslateSort(JsonValue value, const FieldTypes& fields,
                   SearchRequest& out) {
  auto add_entry = [&](JsonValue entry) {
    if (Type(entry, "sort") == simdjson::ondemand::json_type::string) {
      const auto field = String(entry, "sort");
      AddSort(field, {.order = std::string{DefaultOrder(field)}}, fields, out);
      return;
    }
    for (auto field : Object(entry, "sort")) {
      const auto name = std::string{Key(field)};
      auto body = Value(field);
      if (Type(body, "sort") == simdjson::ondemand::json_type::string) {
        AddSort(name, {.order = String(body, "sort")}, fields, out);
        continue;
      }
      if (name == kGeoSort) {
        AddGeoSort(body, fields, out);
        continue;
      }
      AddSort(name, ReadSortOptions(body, name), fields, out);
    }
  };

  if (Type(value, "sort") == simdjson::ondemand::json_type::array) {
    ForEachElement(value, "sort", add_entry);
  } else {
    add_entry(value);
  }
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
  if (IsNanos(field) && (missing == "0" || text != missing)) {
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
      const auto field =
        SortedField(fields, keys[count].name, keys[count].unmapped_type);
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
      after = !keys[i].nulls_first
                ? tied.empty() ? "FALSE" : tied
                : absl::StrCat("(", name, " IS NOT NULL",
                               tied.empty() ? "" : " OR ", tied, ")");
      continue;
    }
    after = absl::StrCat(
      "(", name, keys[i].descending ? " < " : " > ",
      keys[i].descending ? at->first : at->last,
      keys[i].nulls_first ? "" : absl::StrCat(" OR ", name, " IS NULL"),
      tied.empty() ? "" : " OR ", tied, ")");
  }
  return after;
}

// The date_trunc unit of a calendar_interval.
std::string_view TruncUnit(std::string_view interval) {
  struct Unit {
    std::string_view name;
    std::string_view symbol;
  };
  static constexpr Unit kUnits[] = {
    {"minute", "1m"}, {"hour", "1h"},    {"day", "1d"},  {"week", "1w"},
    {"month", "1M"},  {"quarter", "1q"}, {"year", "1y"},
  };
  const auto unit = absl::c_find_if(kUnits, [&](const Unit& each) {
    return interval == each.name || interval == each.symbol;
  });
  if (unit == std::end(kUnits)) {
    Fail(
      absl::StrCat("calendar_interval [", interval, "] is not supported yet"));
  }
  return unit->name;
}

Aggregation::Bucket ReadAggregationFilter(std::string_view key, JsonValue value,
                                          const Scope& scope) {
  auto clause = TranslateQuery(value, scope);
  return {std::string{key}, {std::move(clause.condition), clause.uses_match}};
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

Aggregation::Kind ReadAggregationKind(std::string_view type) {
  using enum Aggregation::Kind;
  struct Named {
    std::string_view name;
    Aggregation::Kind kind;
  };
  static constexpr Named kKinds[] = {
    {"terms", kTerms},
    {"date_histogram", kDateHistogram},
    {"min", kMin},
    {"max", kMax},
    {"avg", kAvg},
    {"sum", kSum},
    {"value_count", kValueCount},
    {"cardinality", kCardinality},
    {"stats", kStats},
    {"missing", kMissing},
    {"filter", kFilter},
    {"filters", kFilters},
  };
  const auto found = absl::c_find_if(
    kKinds, [&](const Named& each) { return each.name == type; });
  if (found != std::end(kKinds)) {
    return found->kind;
  }
  if (absl::c_linear_search(kOtherAggregations, type)) {
    Fail(absl::StrCat("aggregation type [", type, "] is not supported yet"));
  }
  Fail(absl::StrCat("Unknown aggregation type [", type, "]"),
       "parsing_exception");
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
    agg.kind = ReadAggregationKind(key);
    if (agg.kind == Aggregation::Kind::kFilter) {
      auto filter = Value(entry);
      if (Type(filter, key) != simdjson::ondemand::json_type::object) {
        Fail(absl::StrCat("Expected [START_OBJECT] under [filter] in [", name,
                          "]"),
             "parsing_exception");
      }
      agg.filters.push_back(ReadAggregationFilter({}, filter, scope));
      continue;
    }
    if (agg.kind == Aggregation::Kind::kFilters) {
      ReadAggregationFilters(Value(entry), scope, agg);
      continue;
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
  const auto field = FindField(fields, agg.field);
  if (field.kind == FieldKind::Vector ||
      (field.kind == FieldKind::Boolean &&
       agg.kind == Aggregation::Kind::kDateHistogram) ||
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
  if (agg.kind == Aggregation::Kind::kDateHistogram) {
    if (field.kind == FieldKind::Number) {
      Fail(absl::StrCat("[date_histogram] on field [", agg.field, "] of type [",
                        field.type, "] is not supported yet"));
    }
    if (agg.interval.empty()) {
      Fail(absl::StrCat("aggregation [", name, "] requires calendar_interval"));
    }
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
  int32_t value = 0;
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

Collapse ReadCollapse(JsonValue value, const FieldTypes& fields) {
  Collapse out;
  for (auto entry : Object(value, "collapse")) {
    const auto key = Key(entry);
    auto given = Value(entry);
    if (key == "field") {
      out.field = String(given, "collapse.field");
    } else if (key == "inner_hits") {
      Fail("[collapse] with [inner_hits] is not supported yet");
    } else if (key != "max_concurrent_group_searches") {
      Fail(absl::StrCat("[collapse] unknown field [", key, "]"),
           "x_content_parse_exception");
    }
  }
  if (out.field.empty()) {
    Fail("no collapse field specified");
  }
  const auto field = FindField(fields, out.field);
  if (field.kind == FieldKind::Unmapped) {
    return out;
  }
  if (field.name == "_id" ||
      !(field.type == "keyword" ||
        (field.kind == FieldKind::Number && field.factor == 0))) {
    Fail(absl::StrCat("collapse is not supported for the field [", out.field,
                      "] of the type [", field.type, "]"));
  }
  out.column = field.sql;
  return out;
}

// The hits show the value that they stand for.
void ApplyCollapse(const FieldTypes& fields, SearchRequest& out) {
  const auto& name = out.collapse->field;
  if (out.nearest) {
    Fail("[knn] together with [collapse] is not supported yet");
  }
  if (!out.cursor.empty() &&
      (out.sort_fields.size() != 1 || out.sort_fields.front().name != name)) {
    Fail(
      "Cannot use [collapse] in conjunction with [search_after] unless the "
      "search is sorted on the same field. Multiple sort fields are not "
      "allowed.");
  }
  if (!out.collapse->column.empty()) {
    AddHitField(FindField(fields, name), {}, true, fields, out);
  }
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
        const auto order = colon == std::string_view::npos
                             ? DefaultOrder(field)
                             : entry.substr(colon + 1);
        AddSort(field, {.order = std::string{order}}, fields, out);
      }
    }
  }
  ReadSourceFilter(query, out.source);
}

float ReadMinScore(std::string_view text) {
  const auto bound = ReadDouble(text);
  if (!bound || !std::isfinite(static_cast<float>(*bound))) {
    Fail(absl::StrCat(
      "Failed to parse float parameter [min_score] with value [", text, "]"));
  }
  return static_cast<float>(*bound);
}

void RequireExplainable(const SearchRequest& request) {
  if (request.index_score == IndexScore::Read) {
    Fail("[explain] of a [function_score] query is not supported yet");
  }
}

void FinishQuery(Clause clause, std::optional<float> min_score,
                 SearchRequest& out) {
  auto& score = clause.score;
  const bool varies =
    clause.index_score >= IndexScore::Varying || !score.varying.empty();
  if (min_score) {
    if (clause.Ranks() || varies) {
      clause.condition =
        Condition::Cat("(", WithOptional(clause), ") AND ",
                       TotalScoreSql(clause.index_score, ScoreSql(score)),
                       " >= ", NumberSql(*min_score), "::FLOAT");
      clause.optional = {};
      out.has_min_score = true;
    } else if (static_cast<float>(score.constant) < *min_score) {
      clause.condition = Condition::None();
    }
  }
  // A document that every term matches scores more than any other. The terms of
  // one field exclude each other.
  if (clause.terms && clause.terms->size() > 1 && score.varying.empty() &&
      varies && !min_score) {
    irs::containers::FlatHashSet<std::string_view> fields;
    if (absl::c_all_of(*clause.terms, [&](const Clause::Term& term) {
          return fields.insert(term.field).second;
        })) {
      std::vector<Condition> indexed;
      std::vector<Condition> rest;
      for (const auto& term : *clause.terms) {
        (term.indexed ? indexed : rest)
          .push_back(term.condition.Without(Condition::Use::Score));
      }
      if (!indexed.empty()) {
        rest.push_back(Condition::All(indexed).Hidden());
      }
      out.best = Condition::All(rest);
    }
  }
  if (score.varying.empty()) {
    out.score = score.constant;
  } else {
    out.score_sql = ScoreSql(score);
    out.score = 0;
  }
  out.where = std::move(clause.condition);
  out.optional = std::move(clause.optional);
  out.uses_match = clause.uses_match;
  out.index_score = clause.index_score;
}

Scope UnscoredScope(const FieldTypes& fields, SearchRequest& request) {
  return {.fields = fields,
          .index = request.index,
          .lookups = &request.lookups,
          .scoring = Scoring::None,
          .dates = {.clock = request.clock},
          .filters = request.filters};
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
  auto clause = MatchAll(scope);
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

double ReadKnnNumber(JsonValue value, std::string_view what) {
  const auto number = ReadDouble(Text(value, what));
  if (!number || !std::isfinite(static_cast<float>(*number))) {
    Fail(absl::StrCat("[knn] failed to parse field [", what, "]"),
         "x_content_parse_exception");
  }
  return *number;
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
        values.push_back(NumberSql(ReadKnnNumber(item, key)));
      });
      knn.vector = absl::StrCat("[", absl::StrJoin(values, ","), "]");
    } else if (key == "k") {
      knn.k = Int(given, key);
    } else if (key == "num_candidates") {
      knn.candidates = Int(given, key);
    } else if (key == "similarity") {
      knn.similarity = ReadKnnNumber(given, key);
    } else if (key == "boost") {
      knn.boost = ReadBoost(given, kWhat);
    } else if (key == "filter") {
      auto unscored = scope;
      unscored.scoring = Scoring::None;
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

std::vector<Knn> ReadKnn(JsonValue value, const Scope& scope) {
  std::vector<Knn> out;
  if (Type(value, "knn") == simdjson::ondemand::json_type::object) {
    out.push_back(ReadKnnSearch(value, scope));
  } else {
    ForEachElement(value, "knn", [&](JsonValue item) {
      out.push_back(ReadKnnSearch(item, scope));
    });
  }
  return out;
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
  FinishQuery(knn.filter ? *std::move(knn.filter) : Clause{.indexed = true},
              std::nullopt, out);
  out.nearest.emplace();
  if (field.kind == FieldKind::Unmapped) {
    out.where = Condition::None();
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
  nearest.condition.Append(
    absl::StrCat(kDistanceColumn, " <= 'Infinity'::FLOAT"));
  if (knn.similarity) {
    nearest.condition.Append(absl::StrCat(
      " AND (", absl::Substitute(measure.similarity, kDistanceColumn),
      ")::FLOAT", measure.closer_below ? " <= " : " >= ",
      NumberSql(measure.closer_below ? std::abs(*knn.similarity)
                                     : *knn.similarity),
      "::FLOAT"));
  }
  if (min_score) {
    nearest.condition.Append(absl::StrCat(" AND (", out.score_sql,
                                          ")::FLOAT >= ", NumberSql(*min_score),
                                          "::FLOAT"));
    out.has_min_score = true;
  }
}

// What the query looks for, but not what it excludes.
std::vector<Mark> MarksOf(std::string_view query, const FieldTypes& fields,
                          SearchRequest& out) {
  std::vector<Mark> marks;
  if (!query.empty()) {
    auto scope = UnscoredScope(fields, out);
    scope.marks = &marks;
    TranslateJson(query, scope);
  }
  return marks;
}

void AddHighlight(const Field& field, const HighlightOptions& options,
                  std::span<const Mark> marks, SearchRequest& out) {
  const bool text = field.kind == FieldKind::Text;
  std::vector<std::string_view> found;
  for (const auto& mark : marks) {
    if (mark.dictionary.empty() == text ||
        (mark.field != field.term && !(text && options.any_field))) {
      continue;
    }
    if (text && mark.dictionary != field.dictionary) {
      Fail(absl::StrCat("[require_field_match] with fields that have other ",
                        "analyzers than [", field.name,
                        "] is not supported yet"));
    }
    found.push_back(mark.sql);
  }
  if (found.empty() && options.no_match_size <= 0) {
    return;
  }
  std::string matches = "NULL";
  if (!found.empty() && text) {
    matches = absl::StrCat(
      "CASE WHEN length(", field.column, ") <= ", kMaxHighlighted,
      " THEN ts_offsets(",
      SqlLiteral(absl::StrCat(connector::kEsSchema, ".", field.dictionary)),
      ", ", field.column, ", ts_any([", absl::StrJoin(found, "::tsquery, "),
      "::tsquery]), 0) END");
  } else if (!found.empty()) {
    matches = absl::StrCat("CASE WHEN (", absl::StrJoin(found, ") OR ("),
                           ") THEN [0, strlen(", field.column, ")] END");
  }
  out.highlights.push_back({
    .name = std::string{field.name},
    .options = options,
    .value = field.ignore_above.empty()
               ? field.column
               : absl::StrCat("CASE WHEN ", field.sql, " IS NOT NULL THEN ",
                              field.column, " END"),
    .matches = std::move(matches),
    .analyzed = text,
  });
}

void AddHighlights(std::span<const HighlightedField> requested,
                   const FieldTypes& fields, SearchRequest& out) {
  const auto marks = MarksOf(out.query_raw, fields, out);
  for (const auto& [name, options] : requested) {
    const auto own = MarksOf(options.query, fields, out);
    const auto add = [&](std::string_view each) {
      const auto field = FindField(fields, each);
      const bool known = field.type == "text" ||
                         field.type == "match_only_text" ||
                         field.type == "keyword";
      if (!known && !each.starts_with('_') && options.no_match_size > 0 &&
          field.kind != FieldKind::Unmapped && each == name) {
        Fail(absl::StrCat("[highlight] of the field [", each, "] of type [",
                          field.type, "] is not supported yet"));
      }
      if (known && !each.starts_with('_') &&
          absl::c_none_of(out.highlights, [&](const Highlight& other) {
            return other.name == each;
          })) {
        AddHighlight(field, options, options.query.empty() ? marks : own, out);
      }
    };
    if (!absl::StrContains(name, '*')) {
      add(name);
      continue;
    }
    std::vector<std::string_view> names;
    for (const auto& [mapped, type] : fields) {
      if (MatchesWildcard(mapped, name)) {
        names.emplace_back(mapped);
      }
    }
    absl::c_sort(names);
    absl::c_for_each(names, add);
  }
}

// The documents an alias shows.
Clause AliasClause(Scope scope) {
  const auto filters = std::exchange(scope.filters, {});
  scope.scoring = Scoring::None;
  utils::JsonParser json;
  JsonValue value;
  if (json.Parse(filters) != simdjson::SUCCESS ||
      json.Document().get_value().get(value) != simdjson::SUCCESS) {
    Fail("malformed alias filter");
  }
  return AnyOf(scope, TranslateGroup(value, scope, "filter"), 1,
               /*best=*/false);
}

// The neighbours as a clause among others: a statement of its own finds them.
Clause KnnClause(const Scope& scope, Knn knn) {
  if (!scope.filters.empty()) {
    std::vector<Clause> filters;
    filters.push_back(AliasClause(scope));
    if (knn.filter) {
      filters.push_back(*std::move(knn.filter));
    }
    auto unscored = scope;
    unscored.scoring = Scoring::None;
    knn.filter = AllOf(unscored, std::move(filters));
  }
  knn.boost = CheckedBoost(knn.boost * scope.boost);
  SearchTarget search{.index = std::string{scope.index}};
  FinishKnn(std::move(knn), std::nullopt, scope.fields, search.spec);
  if (search.spec.where.MatchesNone()) {
    return MatchNone();
  }
  SearchNearest(search);
  const auto* const rows =
    Lookup(scope, absl::StrCat("SELECT \"_id\", (", search.spec.score_sql,
                               ")::FLOAT FROM ", SearchRelation(search),
                               " AS t WHERE ",
                               search.spec.where.Sql(Condition::Use::Filter)));
  if (rows == nullptr || rows->empty()) {
    return MatchNone();
  }
  auto out = ColumnClause(
    scope, Condition{absl::StrCat(
             "\"_id\" IN (",
             absl::StrJoin(*rows, ", ",
                           [](std::string* sql, const auto& row) {
                             absl::StrAppend(sql, SqlLiteral(row[0]));
                           }),
             ")")});
  if (scope.Scored()) {
    out.score = {.varying = absl::StrCat(
                   "coalesce((SELECT s FROM (VALUES ",
                   absl::StrJoin(*rows, ", ",
                                 [](std::string* sql, const auto& row) {
                                   absl::StrAppend(sql, "(", SqlLiteral(row[0]),
                                                   ", ", row[1], "::FLOAT)");
                                 }),
                   ") AS v(i, s) WHERE i = \"_id\"), 0)")};
  }
  return out;
}

Clause TranslateKnn(JsonValue value, const Scope& outer) {
  auto scope = outer;
  scope.marks = nullptr;
  auto knn = ReadKnnSearch(value, scope);
  if (outer.marks != nullptr) {
    return MatchNone();
  }
  if (!knn.k) {
    knn.k = std::min(scope.size, knn.candidates.value_or(scope.size));
  }
  return KnnClause(scope, std::move(knn));
}

// What of the body and the parameters is right or wrong without the index.
void ReadSearch(std::string_view body, std::span<const HttpParam> query,
                const FieldTypes& fields, bool plain_total,
                SearchRequest& out) {
  Scope scope{
    .fields = fields,
    .index = out.index,
    .lookups = &out.lookups,
    .dates = {.clock = out.clock},
    .filters = out.filters,
  };
  std::optional<float> min_score;
  std::vector<Knn> knn;
  std::string highlight;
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
      } else if (key == "highlight") {
        auto value = Value(entry);
        if (Type(value, key) != simdjson::ondemand::json_type::object) {
          FailToken(value, key);
        }
        std::string_view raw;
        if (value.raw_json().get(raw) != simdjson::SUCCESS) {
          Fail("malformed [highlight]");
        }
        highlight = raw;
      } else if (key == "collapse") {
        out.collapse = ReadCollapse(Value(entry), fields);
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
  }
  scope.size = out.size;
  out.searches_nearest = !knn.empty();
  if (knn.size() == 1 && out.query_raw.empty()) {
    FinishKnn(std::move(knn.front()), min_score, fields, out);
  } else {
    auto clause = !out.query_raw.empty() ? TranslateJson(out.query_raw, scope)
                  : knn.empty()          ? MatchAll(scope)
                                         : MatchNone();
    if (!knn.empty()) {
      std::vector<Clause> clauses;
      clauses.push_back(std::move(clause));
      for (auto& search : knn) {
        search.k = search.k.value_or(out.size);
        clauses.push_back(KnnClause(scope, std::move(search)));
      }
      clause = AnyOf(scope, std::move(clauses), 1, /*best=*/false);
    }
    FinishQuery(std::move(clause), min_score, out);
  }
  if (out.collapse) {
    ApplyCollapse(fields, out);
  }
  if (!highlight.empty()) {
    AddHighlights(ReadHighlight(highlight), fields, out);
  }
  if (out.explain) {
    RequireExplainable(out);
  }
  if (!FindParam(query, "scroll").empty()) {
    if (out.collapse) {
      Fail("Validation Failed: 1: cannot use `collapse` in a scroll context;",
           "action_request_validation_exception");
    }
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

bool HasPositions(std::string_view index_options) {
  return index_options == "positions" || index_options == "offsets";
}

namespace {

void ReadOption(std::string_view key, simdjson::ondemand::value value,
                FieldType& out) {
  static constexpr auto kTexts =
    std::to_array<std::pair<std::string_view, std::string FieldType::*>>({
      {"type", &FieldType::type},
      {"format", &FieldType::format},
      {"dictionary", &FieldType::dictionary},
      {"search_dictionary", &FieldType::search_dictionary},
      {"quote_dictionary", &FieldType::quote_dictionary},
      {"normalization", &FieldType::normalization},
      {"path", &FieldType::target},
      {"scorer", &FieldType::scorer},
      {"similarity", &FieldType::similarity},
      {"value", &FieldType::value},
    });
  static constexpr auto kFlags =
    std::to_array<std::pair<std::string_view, bool FieldType::*>>({
      {"indexed", &FieldType::indexed},
      {"store", &FieldType::store},
      {"doc_values", &FieldType::doc_values},
    });
  for (const auto& [name, member] : kTexts) {
    if (key == name) {
      out.*member = std::string_view{value.get_string()};
      return;
    }
  }
  for (const auto& [name, member] : kFlags) {
    if (key == name) {
      out.*member = bool{value.get_bool()};
      return;
    }
  }
  if (key == "index_options" &&
      value.type() == simdjson::ondemand::json_type::string) {
    out.positions = HasPositions(value.get_string());
  } else if (key == "ignore_above") {
    out.ignore_above = absl::StrCat(int64_t{value.get_int64()});
  } else if (key == "dims") {
    out.dims = int64_t{value.get_int64()};
  } else if (key == "scaling_factor") {
    out.scaling_factor = double{value.get_double()};
  }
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
      if (section_key == "max_result_window") {
        out.max_result_window = section.value().get_int64();
        continue;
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
          if (key == "ignore_above") {
            out[name].column = name;
          }
          if (key != "fields") {
            ReadOption(key, param.value(), out[name]);
          } else {
            for (auto sub : param.value().get_object()) {
              FieldType alias{.type = "keyword", .column = std::string{name}};
              const std::string subfield{std::string_view{sub.unescaped_key()}};
              const auto path = absl::StrCat(name, ".", subfield);
              for (auto option : sub.value().get_object()) {
                ReadOption(option.unescaped_key(), option.value(), alias);
              }
              if (alias.type == "text") {
                alias.subfield = subfield;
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
      out.after =
        Condition{TranslateSearchAfter(values, out.sort_fields, fields)};
    }
    if (out.from + out.size > fields.max_result_window) {
      Fail(FindParam(query, "scroll").empty()
             ? absl::StrCat(
                 "Result window is too large, from + size must be less than or "
                 "equal to: [",
                 fields.max_result_window, "] but was [", out.from + out.size,
                 "]. See the scroll api for a more efficient way to request "
                 "large data sets. This limit can be set by changing the "
                 "[index.max_result_window] index level setting.")
             : absl::StrCat(
                 "Batch size is too large, size must be less than or equal to: "
                 "[",
                 fields.max_result_window, "] but was [", out.size,
                 "]. Scroll batch sizes cost as much memory as result windows "
                 "so they are controlled by the [index.max_result_window] "
                 "index level setting."));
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
           auto scope = UnscoredScope(fields, out);
           scope.size = out.size;
           FinishQuery(TranslateJson(query_json, scope), std::nullopt, out);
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
      auto scope = UnscoredScope(fields, request);
      scope.scoring = Scoring::Hidden;
      auto clause = TranslateQuery(filter, scope);
      out.emplace_back(std::move(clause.condition), clause.uses_match,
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
    connector::EsClock clock;
    SearchRequest request{.clock = &clock};
    TranslateJson(query, UnscoredScope(fields, request));
  } catch (const DslError& e) {
    return e.reason;
  } catch (const std::exception& e) {
    return e.what();
  }
  return {};
}

Condition InText(std::string_view index, const Condition& condition) {
  return Condition::Cat("\"_id\" IN (SELECT \"_id\" FROM ", TextRelation(index),
                        " WHERE ", condition.Without(Condition::Use::Scan),
                        ")");
}

std::string TotalScoreSql(IndexScore index_score, std::string_view score) {
  const bool adds =
    index_score != IndexScore::None && index_score != IndexScore::Read;
  if (score == "0" || score.empty()) {
    return adds ? "BM25(t.tableoid)" : "0::FLOAT";
  }
  return absl::StrCat("(", adds ? "BM25(t.tableoid) + " : "", score,
                      ")::FLOAT");
}

std::string WholeScoreSql(const SearchRequest& request) {
  auto sum = request.score_sql;
  if (request.score != 0) {
    AddTerm(sum, NumberSql(request.score));
  }
  return TotalScoreSql(request.index_score, sum);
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
              {.fields = fields,
               .index = out.index,
               .lookups = &out.lookups,
               .dates = {.clock = out.clock},
               .filters = out.filters},
              std::nullopt, /*required=*/true, out,
              [](std::string_view, JsonValue) { return false; });
    RequireExplainable(out);
  });
}

}  // namespace sdb::network::http::es
