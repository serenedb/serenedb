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

#include <string_view>

#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/parser_buffers.hpp"
#include "simdjson.h"

namespace duckdb {

enum class JSONNumberKind : uint8_t {
  SIGNED,
  UNSIGNED,
  DOUBLE,
  RAW,
};

enum class JSONNumberRaw : uint8_t {
  NEVER,
  UNCHECKED,
  CHECKED,
};

struct JSONNumber {
  JSONNumberKind kind;
  union {
    int64_t signed_integer;
    uint64_t unsigned_integer;
    double real;
  };
};

simdjson::error_code ReadJSONNumber(simdjson::ondemand::value& value,
                                    std::string_view token, JSONReadFlags flags,
                                    JSONNumberRaw raw, JSONNumber& result);

struct JSONCheckVisitor {
  simdjson::error_code on_object_start() { return simdjson::SUCCESS; }
  simdjson::error_code on_object_end(uint32_t) { return simdjson::SUCCESS; }
  simdjson::error_code on_array_start() { return simdjson::SUCCESS; }
  simdjson::error_code on_array_end(uint32_t) { return simdjson::SUCCESS; }
  simdjson::error_code on_key(std::string_view) { return simdjson::SUCCESS; }
  simdjson::error_code on_string(std::string_view) { return simdjson::SUCCESS; }
  simdjson::error_code on_int64(int64_t, const char*) {
    return simdjson::SUCCESS;
  }
  simdjson::error_code on_uint64(uint64_t, const char*) {
    return simdjson::SUCCESS;
  }
  simdjson::error_code on_double(double, const char*) {
    return simdjson::SUCCESS;
  }
  simdjson::error_code on_bool(bool) { return simdjson::SUCCESS; }
  simdjson::error_code on_null() { return simdjson::SUCCESS; }
  simdjson::error_code on_big_integer(const char*) { return simdjson::SUCCESS; }
};

inline simdjson::error_code ReserveJSONParser(
  simdjson::ondemand::parser& parser, size_t len) {
#ifdef SIMDJSON_DEVELOPMENT_CHECKS
  if (len > parser.capacity() || len > parser.max_depth()) {
    return parser.allocate(len, len);
  }
#endif
  return simdjson::SUCCESS;
}

inline bool JSONPlainString(simdjson::ondemand::value& value,
                            std::string_view& content) {
  const auto token = TrimJSONToken(value.raw_json_token());
  if (token.size() < 2 || token.front() != '"') {
    return false;
  }
  content = token.substr(1, token.size() - 2);
  return !JSON_ESCAPED_BYTES.In(content);
}

struct JSONSource {
  std::string_view Original(std::string_view view) const {
    return original
             ? std::string_view(original + (view.data() - input), view.size())
             : view;
  }
  std::string_view Token(std::string_view token) const {
    if (!commas) {
      return Original(token);
    }
    const auto offset = static_cast<idx_t>(token.data() - input);
    auto end = offset + token.size();
    const auto comma = absl::c_lower_bound(*commas, offset);
    if (comma != commas->end() && *comma < end) {
      end = *comma;
    }
    return std::string_view(original + offset, end - offset);
  }

  const char* input = nullptr;
  const char* original = nullptr;
  const irs::TrackedVector<idx_t>* commas = nullptr;
  bool checked = false;
};

class JSONReader {
 public:
  template<typename READ>
  static bool Read(JSONTreeParser& parser, const char* data, idx_t len,
                   JSONParseError& error, READ&& read) {
    for (const bool first : {true, false}) {
      simdjson::ondemand::document document;
      JSONSource source;
      auto code = Open(parser, data, len, first, document, source);
      if (!code) {
        code = read(document, source);
      }
      if (!code) {
        return true;
      }
      if (!Recover(parser, data, len, first, code, error)) {
        return false;
      }
    }
    return false;
  }

  template<JSONPathOutput OUTPUT>
  static simdjson::error_code Match(
    JSONTreeParser& parser, simdjson::ondemand::document& document,
    const JSONPathTree& tree,
    JSONPathMatches<typename JSONPathValue<OUTPUT>::T>& matches);

  static simdjson::error_code Open(JSONTreeParser& parser, const char* data,
                                   idx_t len, bool first,
                                   simdjson::ondemand::document& document,
                                   JSONSource& source);

 private:
  static bool Recover(JSONTreeParser& parser, const char* data, idx_t len,
                      bool first, simdjson::error_code code,
                      JSONParseError& error);
};

}  // namespace duckdb
