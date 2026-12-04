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

#include <absl/strings/numbers.h>
#include <simdjson.h>

#include <duckdb/common/json_document.hpp>
#include <duckdb/common/json_raw_reader.hpp>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "pg/types/json.h"

namespace sdb::connector {

enum class JsonOutputType {
  JSON,
  TEXT,
};

template<typename T>
T Unwrap(simdjson::simdjson_result<T>&& result) {
  T value;
  if (const auto error = std::move(result).get(value);
      error != simdjson::SUCCESS) {
    pg::ThrowInvalidJson(error);
  }
  return value;
}

inline bool IsNanOrInfinity(std::string_view token) {
  double value;
  return duckdb::ParseJSONInfOrNan(token, value);
}

inline std::string_view RawToken(simdjson::ondemand::value& value) {
  return value.raw_json_token();
}

inline std::string_view RawToken(simdjson::ondemand::document& doc) {
  std::string_view token;
  if (doc.raw_json_token().get(token) != simdjson::SUCCESS) {
    return {};
  }
  return token;
}

template<typename T>
simdjson::ondemand::json_type NumberIfNanOrInfinity(
  T& value, simdjson::ondemand::json_type type) {
  if ((type == simdjson::ondemand::json_type::null ||
       type == simdjson::ondemand::json_type::unknown) &&
      IsNanOrInfinity(RawToken(value))) {
    return simdjson::ondemand::json_type::number;
  }
  return type;
}

template<typename T>
simdjson::ondemand::json_type TypeOf(T& value) {
  return NumberIfNanOrInfinity(value, Unwrap(value.type()));
}

class JsonParser {
 public:
  template<typename Reader>
  decltype(auto) Read(std::string_view json, Reader&& read) {
    return _reader.Read(json, std::forward<Reader>(read));
  }

  std::string_view Original(std::string_view view) const {
    return _reader.Original(view);
  }

  std::string_view Token(std::string_view token) const {
    return _reader.Token(token);
  }

  simdjson::ondemand::document GetJsonDocument() {
    simdjson::ondemand::document doc;
    if (const auto ec = _reader.Iterate().get(doc); ec != simdjson::SUCCESS) {
      pg::ThrowInvalidJson(ec);
    }
    if (const auto ec = doc.type().error(); ec != simdjson::SUCCESS) {
      pg::ThrowInvalidJson(ec);
    }
    return doc;
  }

  static simdjson::simdjson_result<simdjson::ondemand::value> GetByIndex(
    simdjson::ondemand::array arr, int64_t relative_index) {
    size_t index;
    const auto size = Unwrap(arr.count_elements());
    if (relative_index < 0) {
      if (static_cast<size_t>(-relative_index) > size) {
        return simdjson::simdjson_result<simdjson::ondemand::value>(
          simdjson::OUT_OF_BOUNDS);
      }
      index = size + relative_index;
    } else {
      index = static_cast<size_t>(relative_index);
    }
    return arr.at(index);
  }

  template<JsonOutputType Output>
  std::string_view ExtractByIndex(int64_t index) {
    simdjson::ondemand::value value;
    auto doc = GetJsonDocument();
    if (!Found(doc.get_value().get(value))) {
      return {};
    }
    if (Unwrap(value.type()) != simdjson::ondemand::json_type::array) {
      return {};
    }
    simdjson::ondemand::array arr;
    if (!Found(value.get_array().get(arr))) {
      return {};
    }
    if (!Found(GetByIndex(arr, index).get(value))) {
      return {};
    }
    return ProcessOutput<Output>(value);
  }

  template<JsonOutputType Output>
  std::string_view ExtractByField(std::string_view field) {
    simdjson::ondemand::value value;
    auto doc = GetJsonDocument();
    if (!Found(doc.get_value().get(value))) {
      return {};
    }
    if (Unwrap(value.type()) != simdjson::ondemand::json_type::object) {
      return {};
    }
    if (!Member(value, field)) {
      return {};
    }
    return ProcessOutput<Output>(value);
  }

  template<JsonOutputType Output>
  std::string_view ExtractByPath(const std::vector<std::string>& path) {
    simdjson::ondemand::value value;
    auto doc = GetJsonDocument();
    if (path.empty()) {
      return ProcessOutput<Output>(doc);
    }
    if (!Found(doc.get_value().get(value))) {
      return {};
    }
    for (const auto& key : path) {
      const auto type = Unwrap(value.type());
      if (type == simdjson::ondemand::json_type::array) {
        int64_t index;
        if (!absl::SimpleAtoi(key, &index)) {
          return {};
        }
        simdjson::ondemand::array arr;
        if (!Found(value.get_array().get(arr))) {
          return {};
        }
        if (!Found(GetByIndex(arr, index).get(value))) {
          return {};
        }
      } else if (type == simdjson::ondemand::json_type::object) {
        if (!Member(value, key)) {
          return {};
        }
      } else {
        return {};
      }
    }
    return ProcessOutput<Output>(value);
  }

 private:
  bool Member(simdjson::ondemand::value& value, std::string_view key) {
    simdjson::ondemand::object object;
    bool found = false;
    return Found(value.get_object().get(object)) &&
           Found(duckdb::FindJSONMember(object, key, false, value, found)) &&
           found;
  }

  bool Found(simdjson::error_code error) const {
    switch (error) {
      case simdjson::SUCCESS:
        return true;
      case simdjson::NO_SUCH_FIELD:
      case simdjson::OUT_OF_BOUNDS:
      case simdjson::INDEX_OUT_OF_BOUNDS:
        return false;
      default:
        if (!_reader.Retried()) {
          pg::ThrowInvalidJson(error);
        }
        return false;
    }
  }

  template<JsonOutputType Output, typename T>
  std::string_view ProcessOutput(T& value) {
    if constexpr (Output == JsonOutputType::TEXT) {
      const auto type = TypeOf(value);
      if (type == simdjson::ondemand::json_type::string) {
        if constexpr (std::is_same_v<T, simdjson::ondemand::value>) {
          std::string_view content;
          if (duckdb::JSONPlainString(value, content)) {
            return content;
          }
        }
        return Unwrap(value.get_string());
      }
      if (type == simdjson::ondemand::json_type::null) {
        return {};
      }
    }
    std::string_view str;
    if (!Found(simdjson::to_json_string(value).get(str))) {
      return {};
    }
    return Original(str);
  }

  duckdb::JSONRawReader _reader;
};

}  // namespace sdb::connector
