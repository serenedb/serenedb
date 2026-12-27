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

#include "network/http/es/function_score.hpp"

#include <absl/algorithm/container.h>
#include <absl/random/random.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/substitute.h>

#include <cmath>
#include <magic_enum/magic_enum.hpp>

#include "connector/functions/es_common.hpp"
#include "network/http/es/dsl_error.hpp"

namespace sdb::network::http::es {
namespace {

[[noreturn]] void FailQuery(std::string_view reason) {
  Fail(absl::StrCat("failed to parse [function_score] query. ", reason),
       "parsing_exception");
}

double ReadNumber(JsonValue value, std::string_view what) {
  const auto text = Text(value, what);
  const auto number = ReadDouble(text);
  if (!number || !std::isfinite(*number)) {
    Fail(absl::StrCat("For input string: \"", text, "\""),
         "number_format_exception");
  }
  return *number;
}

template<typename Mode>
Mode ReadMode(JsonValue value, std::string_view what) {
  const auto text = String(value, what);
  const auto mode =
    magic_enum::enum_cast<Mode>(text, magic_enum::case_insensitive);
  if (!mode) {
    Fail(absl::StrCat("[function_score] has no [", what, "] [", text, "]"));
  }
  return *mode;
}

std::string ErrorSql(std::string_view reason) {
  return absl::StrCat(connector::kEsFailFunction, "(", SqlLiteral(reason), ")");
}

std::string FieldValueSql(JsonValue value, const FunctionFields& fields) {
  constexpr std::string_view kWhat = "field_value_factor";
  constexpr std::pair<std::string_view, std::string_view> kModifiers[] = {
    {"none", "$0"},
    {"log", "log10($0)"},
    {"log1p", "log10($0 + 1)"},
    {"log2p", "log10($0 + 2)"},
    {"ln", "ln($0)"},
    {"ln1p", "ln($0 + 1)"},
    {"ln2p", "ln($0 + 2)"},
    {"square", "($0 * $0)"},
    {"sqrt", "sqrt($0)"},
    // The most that a score can be, as in Elasticsearch.
    {"reciprocal", "CASE WHEN $0 = 0 THEN 3.4028234e38 ELSE 1 / $0 END"},
  };
  std::string field;
  std::optional<double> missing;
  double factor = 1;
  auto modifier = kModifiers[0].second;
  for (auto param : Object(value, kWhat)) {
    const auto key = Key(param);
    if (key == "field") {
      field = String(Value(param), key);
    } else if (key == "factor") {
      factor = ReadNumber(Value(param), key);
    } else if (key == "missing") {
      missing = ReadNumber(Value(param), key);
    } else if (key == "modifier") {
      const auto name = absl::AsciiStrToLower(String(Value(param), key));
      const auto* const found = absl::c_find_if(
        kModifiers, [&](const auto& each) { return each.first == name; });
      if (found == std::end(kModifiers)) {
        Fail(
          absl::StrCat("[field_value_factor] has no [modifier] [", name, "]"));
      }
      modifier = found->second;
    } else {
      Fail(
        absl::StrCat("field_value_factor query does not support [", key, "]"),
        "parsing_exception");
    }
  }
  if (field.empty()) {
    Fail("[field_value_factor] required field 'field' missing",
         "parsing_exception");
  }
  auto sql = fields.value(field, /*number=*/true);
  if (sql.empty()) {
    if (!missing) {
      Fail(absl::StrCat("failed to create query: Unable to find a field mapper "
                        "for field [",
                        field, "]. No 'missing' value defined."),
           "query_shard_exception");
    }
    sql = "NULL";
  }
  sql = absl::StrCat(
    "(coalesce((", sql, ")::DOUBLE, ",
    missing ? DoubleSql(*missing)
            : ErrorSql(absl::StrCat("Missing value for field [", field, "]")),
    ")", factor == 1 ? "" : absl::StrCat(" * ", DoubleSql(factor)), ")");
  sql = absl::Substitute(modifier, sql);
  return absl::StrCat(
    "CASE WHEN ", sql, " >= 0 THEN ", sql, " ELSE ",
    ErrorSql("field value function must not produce negative scores"), " END");
}

std::string RandomSql(JsonValue value, const FunctionFields& fields) {
  std::string seed;
  std::string field = "_id";
  for (auto param : Object(value, "random_score")) {
    const auto key = Key(param);
    if (key == "seed") {
      seed = Text(Value(param), key);
    } else if (key == "field") {
      field = String(Value(param), key);
    } else {
      Fail(absl::StrCat("random_score query does not support [", key, "]"),
           "parsing_exception");
    }
  }
  if (seed.empty()) {
    seed = absl::StrCat(absl::Uniform<uint64_t>(absl::BitGen{}));
    field = "_id";
  }
  const auto sql = fields.value(field, /*number=*/false);
  if (sql.empty()) {
    Fail(absl::StrCat("failed to create query: Field [", field,
                      "] is not mapped and cannot be used as a source of "
                      "random numbers."),
         "query_shard_exception");
  }
  return absl::StrCat("(hash(", sql, ", ", SqlLiteral(seed),
                      ") / 18446744073709551616::DOUBLE)");
}

std::string DecaySql(std::string_view shape, JsonValue value,
                     const FunctionFields& fields) {
  std::optional<Decay> decay;
  for (auto param : Object(value, shape)) {
    const auto key = std::string{Key(param)};
    if (key == "multi_value_mode") {
      Fail("[multi_value_mode] is not supported yet");
    }
    if (decay) {
      Fail(absl::StrCat("[", shape, "] with several fields is not supported"));
    }
    decay = fields.decay(key, Value(param));
  }
  if (!decay) {
    Fail("malformed score function score parameters.", "parsing_exception");
  }
  const auto& [distance, scale, at] = *decay;
  if (shape == "linear") {
    return absl::StrCat("greatest(1 - ", distance, " * ",
                        DoubleSql((1 - at) / scale), ", 0)");
  }
  // A smaller power is an error, and as a score it is 0 anyway.
  return absl::StrCat(
    "exp(greatest(", distance, " * ",
    shape == "exp"
      ? DoubleSql(std::log(at) / scale)
      : absl::StrCat(distance, " * ", DoubleSql(std::log(at) / scale / scale)),
    ", -110))");
}

}  // namespace

bool FunctionScore::ReadFunction(std::string_view key, JsonValue value,
                                 const FunctionFields& fields, Function& out) {
  if (key == "weight") {
    out.weight = ReadNumber(value, key);
    if (*out.weight < 0) {
      Fail("[weight] cannot be negative for a filtering function");
    }
    return true;
  }
  const auto read = [&] -> std::string {
    if (key == "field_value_factor") {
      return FieldValueSql(value, fields);
    }
    if (key == "random_score") {
      return RandomSql(value, fields);
    }
    if (key == "gauss" || key == "exp" || key == "linear") {
      return DecaySql(key, value, fields);
    }
    if (key == "script_score") {
      Fail("[script_score] is not supported yet");
    }
    return {};
  };
  auto sql = read();
  if (sql.empty()) {
    return false;
  }
  if (!out.value.empty()) {
    FailQuery(
      absl::StrCat("already found a function, now encountering [", key, "]."));
  }
  out.value = std::move(sql);
  return true;
}

bool FunctionScore::Read(std::string_view key, JsonValue value,
                         const FunctionFields& fields) {
  if (key == "score_mode") {
    _score_mode = ReadMode<ScoreMode>(value, key);
    return true;
  }
  if (key == "boost_mode") {
    _boost_mode = ReadMode<BoostMode>(value, key);
    return true;
  }
  if (key == "max_boost") {
    _max_boost = ReadNumber(value, key);
    if (*_max_boost < 0) {
      Fail("[max_boost] cannot be negative");
    }
    return true;
  }
  if (key == "min_score") {
    Fail("[function_score] with [min_score] is not supported yet");
  }
  const bool list = key == "functions";
  if (Function function; !list && !ReadFunction(key, value, fields, function)) {
    return false;
  } else if (_list || !_single.empty()) {
    FailQuery(absl::StrCat("already found [", _list ? "functions" : _single,
                           "], now encountering [", key, "]."));
  } else if (!list) {
    _single = key;
    _functions.push_back(std::move(function));
    return true;
  }
  _list = true;
  ForEachElement(value, key, [&](JsonValue item) {
    auto& function = _functions.emplace_back();
    for (auto param : Object(item, "functions")) {
      const auto name = Key(param);
      if (name == "filter") {
        function.filter = fields.filter(Value(param));
      } else if (!ReadFunction(name, Value(param), fields, function)) {
        FailQuery(absl::StrCat("field [", name, "] is not supported"));
      }
    }
    if (function.value.empty() && !function.weight) {
      FailQuery("an entry in functions list is missing a function.");
    }
  });
  return true;
}

// The functions as one, 1 for a document that none of the filters takes.
std::string FunctionScore::Factor() const {
  const auto value = [](const Function& function) {
    return !function.weight ? function.value
           : function.value.empty()
             ? DoubleSql(*function.weight)
             : absl::StrCat(DoubleSql(*function.weight), " * ", function.value);
  };
  const auto join = [&](std::string_view separator, std::string_view otherwise,
                        auto&& of) {
    return absl::StrJoin(
      _functions, separator, [&](std::string* out, const Function& function) {
        if (function.filter.empty()) {
          absl::StrAppend(out, "(", of(function), ")");
        } else {
          absl::StrAppend(out, "CASE WHEN ", function.filter, " THEN ",
                          of(function), " ELSE ", otherwise, " END");
        }
      });
  };
  const auto weight = [](const Function& function) {
    return DoubleSql(function.weight.value_or(1));
  };
  if (_functions.size() == 1 && _functions.front().filter.empty()) {
    return value(_functions.front());
  }
  switch (_score_mode) {
    case ScoreMode::Multiply:
      return join(" * ", "1", value);
    case ScoreMode::Sum:
      return absl::StrCat("CASE WHEN ", join(" + ", "0", weight), " > 0 THEN ",
                          join(" + ", "0", value), " ELSE 1 END");
    case ScoreMode::Avg:
      return absl::StrCat("coalesce((", join(" + ", "0", value), ") / nullif(",
                          join(" + ", "0", weight), ", 0), 1)");
    case ScoreMode::First:
      return absl::StrCat("coalesce(", join(", ", "NULL", value), ", 1)");
    case ScoreMode::Max:
      return absl::StrCat("coalesce(greatest(", join(", ", "NULL", value),
                          "), 1)");
    case ScoreMode::Min:
      return absl::StrCat("coalesce(least(", join(", ", "NULL", value),
                          "), 1)");
  }
  SDB_UNREACHABLE();
}

std::string FunctionScore::Sql(std::string_view score) const {
  auto factor = absl::StrCat("(", Factor(), ")");
  if (_max_boost) {
    factor = absl::StrCat("least(", factor, ", ", DoubleSql(*_max_boost), ")");
  }
  switch (_boost_mode) {
    case BoostMode::Multiply:
      return absl::StrCat("(", score, ") * ", factor);
    case BoostMode::Replace:
      return factor;
    case BoostMode::Sum:
      return absl::StrCat("(", score, " + ", factor, ")");
    case BoostMode::Avg:
      return absl::StrCat("(", score, " + ", factor, ") / 2");
    case BoostMode::Max:
      return absl::StrCat("greatest(", score, ", ", factor, ")");
    case BoostMode::Min:
      return absl::StrCat("least(", score, ", ", factor, ")");
  }
  SDB_UNREACHABLE();
}

}  // namespace sdb::network::http::es
