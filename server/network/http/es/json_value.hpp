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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <fast_float/fast_float.h>
#include <simdjson.h>

#include <cstdint>
#include <exception>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "network/http/es/common.hpp"
#include "network/http/es/dsl_error.hpp"
#include "network/http/response_writer.hpp"
#include "server/utils/simdjson_sink.hpp"

namespace sdb::network::http::es {

// Readers for the JSON of a request. What doesn't fit is a DslError, which
// Guarded and ParseBody answer.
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

inline JsonObject Object(JsonValue value, std::string_view what) {
  JsonObject object;
  if (value.get_object().get(object) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be an object"));
  }
  return object;
}

inline std::string String(JsonValue value, std::string_view what) {
  std::string_view text;
  if (value.get_string().get(text) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be a string"));
  }
  return std::string{text};
}

inline bool Bool(JsonValue value, std::string_view what) {
  bool v = false;
  if (value.get_bool().get(v) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be a boolean"));
  }
  return v;
}

inline int64_t Int(JsonValue value, std::string_view what) {
  int64_t v = 0;
  if (value.get_int64().get(v) != simdjson::SUCCESS) {
    Fail(absl::StrCat("[", what, "] must be an integer"));
  }
  if (!std::in_range<int32_t>(v)) {
    Fail(absl::StrCat("Numeric value (", v, ") of [", what,
                      "] out of range of int (-2147483648 - 2147483647)"),
         "x_content_parse_exception");
  }
  return v;
}

inline simdjson::ondemand::json_type Type(JsonValue& value,
                                          std::string_view what) {
  simdjson::ondemand::json_type type;
  if (value.type().get(type) != simdjson::SUCCESS) {
    Fail(absl::StrCat("malformed [", what, "]"));
  }
  return type;
}

[[noreturn]] inline void FailToken(JsonValue value, std::string_view key) {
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

inline bool IsJsonInteger(std::string_view token) {
  absl::ConsumePrefix(&token, "-");
  return !token.empty() && token.front() != '0' &&
         absl::c_all_of(token, absl::ascii_isdigit);
}

inline std::string_view NumberToken(JsonValue value, std::string_view what) {
  const auto token = absl::StripTrailingAsciiWhitespace(value.raw_json_token());
  if (value.get_number().error() != simdjson::SUCCESS &&
      !IsJsonInteger(token)) {
    Fail(absl::StrCat("malformed number for [", what, "]"),
         "parsing_exception");
  }
  return token;
}

inline std::string Text(JsonValue value, std::string_view what) {
  switch (Type(value, what)) {
    case simdjson::ondemand::json_type::string:
      return String(value, what);
    case simdjson::ondemand::json_type::number:
      return std::string{NumberToken(value, what)};
    case simdjson::ondemand::json_type::boolean:
      return Bool(value, what) ? "true" : "false";
    default:
      Fail(
        absl::StrCat("[", what, "] must be a string, a number or a boolean"));
  }
}

// As Java reads it, except for hexadecimal digits.
inline std::optional<double> ReadDouble(std::string_view text) {
  text = absl::StripAsciiWhitespace(text);
  const bool negative = absl::ConsumePrefix(&text, "-");
  if (!negative) {
    absl::ConsumePrefix(&text, "+");
  }
  double value = 0;
  if (text == "NaN") {
    value = std::numeric_limits<double>::quiet_NaN();
  } else if (text == "Infinity") {
    value = std::numeric_limits<double>::infinity();
  } else {
    if (text.empty() ||
        !(absl::ascii_isdigit(text.front()) || text.front() == '.')) {
      return std::nullopt;
    }
    if (std::string_view{"dDfF"}.contains(text.back())) {
      text.remove_suffix(1);
    }
    const auto* const end = text.data() + text.size();
    const auto [ptr, ec] = fast_float::from_chars(text.data(), end, value);
    if (ec == std::errc::invalid_argument || ptr != end) {
      return std::nullopt;
    }
  }
  return negative ? -value : value;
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

}  // namespace sdb::network::http::es
