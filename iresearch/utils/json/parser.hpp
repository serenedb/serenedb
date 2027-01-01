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

#include <simdjson.h>

#include <cstddef>
#include <cstring>
#include <string>
#include <string_view>

#include "iresearch/utils/debug/assert.hpp"

namespace sdb::utils {

class JsonParser {
 public:
  JsonParser() = default;
  JsonParser(const JsonParser&) = delete;
  JsonParser& operator=(const JsonParser&) = delete;

  simdjson::error_code Parse(std::string_view text) {
    _copy.resize_and_overwrite(
      text.size() + simdjson::SIMDJSON_PADDING, [&](char* data, size_t size) {
        std::memcpy(data, text.data(), text.size());
        std::memset(data + text.size(), ' ', simdjson::SIMDJSON_PADDING);
        return size;
      });
    return Parse(std::string_view{_copy.data(), text.size()}, _copy.size());
  }

  simdjson::error_code Parse(std::string_view text, size_t capacity) {
    SDB_ASSERT(capacity >= text.size() + simdjson::SIMDJSON_PADDING);
    return _parser.iterate(text, capacity).get(_doc);
  }

  simdjson::error_code ParseValue(std::string_view text,
                                  simdjson::ondemand::value& value) {
    const auto error = Parse(text);
    return error == simdjson::SUCCESS ? _doc.get_value().get(value) : error;
  }

  simdjson::ondemand::document& Document() noexcept { return _doc; }

  size_t CopyCapacity() const noexcept {
    const auto capacity = _copy.capacity();
    return capacity > std::string{}.capacity() ? capacity : 0;
  }

 private:
  simdjson::ondemand::parser _parser;
  std::string _copy;
  simdjson::ondemand::document _doc;
};

}  // namespace sdb::utils
