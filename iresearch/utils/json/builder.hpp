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

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <type_traits>

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/json/document.hpp"

namespace sdb::utils {

class JsonBuilder {
 public:
  JsonBuilder() = default;
  explicit JsonBuilder(size_t capacity) { _text.reserve(capacity); }

  void AppendRaw(std::string_view text) { _text += text; }
  void AppendRaw(char c) { _text += c; }

  void AppendQuoted(std::string_view text) {
    Write(duckdb::JSONStringWriter::MaxStringLength(text.size()),
          [&](char* out) {
            return duckdb::JSONStringWriter::WriteString(
              out, text, duckdb::JSONWriteFlags::ALLOW_INVALID_UNICODE);
          });
  }

  template<typename T>
    requires std::is_arithmetic_v<T>
  void Append(T value) {
    if constexpr (std::is_same_v<T, bool>) {
      _text += value ? "true" : "false";
    } else if constexpr (std::is_floating_point_v<T>) {
      Write(duckdb::JSONStringWriter::MAX_DOUBLE_LENGTH, [&](char* out) {
        return duckdb::JSONStringWriter::WriteDouble(
          out, static_cast<double>(value),
          duckdb::JSONWriteFlags::ALLOW_INF_AND_NAN);
      });
    } else if constexpr (std::is_signed_v<T>) {
      Write(duckdb::NumberText::SLACK, [&](char* out) {
        return duckdb::NumberText::WriteSigned(static_cast<int64_t>(value),
                                               out);
      });
    } else {
      Write(duckdb::NumberText::SLACK, [&](char* out) {
        return duckdb::NumberText::WriteUnsigned(static_cast<uint64_t>(value),
                                                 out);
      });
    }
  }

  void Null() { _text += "null"; }
  void Comma() { _text += ','; }
  void Colon() { _text += ':'; }
  void StartObject() { _text += '{'; }
  void EndObject() { _text += '}'; }
  void StartArray() { _text += '['; }
  void EndArray() { _text += ']'; }

  std::string_view View() const { return _text; }
  size_t Size() const { return _text.size(); }
  void Clear() { _text.clear(); }

  template<typename Writer>
  void Write(size_t bound, Writer&& writer) {
    const auto at = _text.size();
    _text.resize_and_overwrite(at + bound, [&](char* data, size_t) {
      const char* end = writer(data + at);
      return static_cast<size_t>(end - data);
    });
  }

 private:
  std::string _text;
};

}  // namespace sdb::utils
