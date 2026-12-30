////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/container/inlined_vector.h>
#include <simdjson.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/builder.hpp"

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

  simdjson::ondemand::document& Document() noexcept { return _doc; }

 private:
  simdjson::ondemand::parser _parser;
  std::string _copy;
  simdjson::ondemand::document _doc;
};

class JsonSink {
  using StringBuilder = sdb::utils::JsonBuilder;

 public:
  explicit JsonSink(StringBuilder& sb) : _sb{&sb} {}

  void OnObjectBegin() { _sb->StartObject(); }
  void OnObjectEnd() { _sb->EndObject(); }

  void OnListBegin() { _sb->StartArray(); }
  void OnListEnd() { _sb->EndArray(); }

  void OnPropertyBegin(std::string_view tag) {
    _sb->AppendQuoted(tag);
    _sb->Colon();
  }

  void OnSeparator() { _sb->Comma(); }

  void WriteValue(bool v) { _sb->AppendRaw(v ? "true" : "false"); }
  void WriteValue(int64_t v) { _sb->Append(v); }
  void WriteValue(uint64_t v) { _sb->Append(v); }
  void WriteValue(double v) { _sb->Append(v); }
  void WriteValue(std::string_view v) { _sb->AppendQuoted(v); }
  void WriteNull() { _sb->Null(); }

 private:
  StringBuilder* _sb;
};

class JsonSource {
  using Document = simdjson::ondemand::document;
  using Value = simdjson::ondemand::value;
  using Object = simdjson::ondemand::object;

 private:
  using ArrayIterator = simdjson::ondemand::array_iterator;
  using ArrayRange = std::pair<ArrayIterator, ArrayIterator>;

 public:
  using JsonType = simdjson::ondemand::json_type;

  explicit JsonSource(Document& doc) : _curr{Take(doc.get_value())} {}

  JsonType Type() {
    JsonType type;
    if (_curr.type().get(type) != simdjson::SUCCESS) [[unlikely]] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG("JSON: malformed value"));
    }
    return type;
  }

  bool ReadBool() { return Read(_curr.get_bool(), JsonType::boolean); }
  int64_t ReadSignedInt64() {
    return Read(_curr.get_int64(), JsonType::number);
  }
  uint64_t ReadUnsignedInt64() {
    return Read(_curr.get_uint64(), JsonType::number);
  }
  double ReadDouble() { return Read(_curr.get_double(), JsonType::number); }
  // Valid until the parser is destroyed or parses another document.
  std::string_view ReadStringView() {
    return Read(_curr.get_string(), JsonType::string);
  }
  std::string ReadString() { return std::string{ReadStringView()}; }

  bool OnNullableBegin() { return !Take(_curr.is_null()); }

  bool OnListBegin() {
    auto arr = Read(_curr.get_array(), JsonType::array);
    auto first = Take(arr.begin());
    auto last = Take(arr.end());
    if (first == last) {
      return false;
    }
    _curr = Take(*first);
    _frames.emplace_back(first, last);
    return true;
  }

  void OnScopeEnd() {
    SDB_ASSERT(!_frames.empty());
    _frames.pop_back();
  }

  bool NextListElement() {
    auto& a = _frames.back();
    ++a.first;
    if (a.first == a.second) {
      return false;
    }
    _curr = Take(*a.first);
    return true;
  }

  template<typename F>
  void ForEachObjectField(F&& callback) {
    auto obj = Read(_curr.get_object(), JsonType::object);
    for (auto field : obj) {
      const std::string_view name = Take(field.unescaped_key());
      _curr = Take(field.value());
      callback(name);
    }
  }

  template<typename F>
  void ForEachListElement(F&& callback) {
    auto arr = Read(_curr.get_array(), JsonType::array);
    for (auto elem : arr) {
      _curr = Take(std::move(elem));
      callback();
    }
  }

 private:
  template<typename T>
  static T Take(simdjson::simdjson_result<T> result) {
    if (const auto error = result.error(); error != simdjson::SUCCESS)
      [[unlikely]] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                      ERR_MSG(simdjson::error_message(error)));
    }
    return std::move(result).value_unsafe();
  }

  template<typename T>
  T Read(simdjson::simdjson_result<T> result, JsonType expected) {
    if (result.error() != simdjson::SUCCESS) [[unlikely]] {
      ThrowTypeMismatch(expected);
    }
    return std::move(result).value_unsafe();
  }

  [[noreturn]] void ThrowTypeMismatch(JsonType expected) {
    JsonType actual;
    const std::string_view found = _curr.type().get(actual) == simdjson::SUCCESS
                                     ? magic_enum::enum_name(actual)
                                     : std::string_view{"invalid JSON"};
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("JSON: expected ", magic_enum::enum_name(expected),
                            " but found ", found));
  }

  Value _curr;
  absl::InlinedVector<ArrayRange, 4> _frames;
};

}  // namespace sdb::utils
