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
#include <absl/strings/str_cat.h>

#include <initializer_list>
#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/name/quoting.hpp"

namespace duckdb {

//! Whether a part of a statement that may be left out is there
template<typename T>
bool IsGiven(const T& member) {
  if constexpr (std::is_enum_v<T>) {
    return true;
  } else if constexpr (requires { static_cast<bool>(member); }) {
    return static_cast<bool>(member);
  } else {
    return !member.empty();
  }
}

template<typename T>
  requires std::is_enum_v<T>
bool IsSpelled(T member, std::initializer_list<std::string_view> words) {
  return absl::c_linear_search(words, magic_enum::enum_name(member));
}

//! Joins the words and values of a statement, for the ToString functions that
//! the grammar generates
class SqlText final {
 public:
  void Word(std::string_view word) {
    if (!_text.empty() && _text.back() != '(') {
      _text.push_back(' ');
    }
    _text.append(word);
  }
  void Open() { Word("("); }
  void Close() { _text.push_back(')'); }
  void End() { _text.push_back(';'); }

  void String(std::string_view text) { Word(SQLString::ToString(text)); }

  void Label(std::string_view name) { Word(SQLLabel::ToString(name)); }

  template<typename T>
  void Name(const T& name) {
    if constexpr (requires { SQLIdentifier::ToString(name); }) {
      Word(SQLIdentifier::ToString(name));
    } else {
      Value(name);
    }
  }

  template<typename T>
  void Value(const T& value) {
    if constexpr (std::is_same_v<T, Identifier>) {
      Name(value);
    } else if constexpr (std::is_enum_v<T>) {
      Word(magic_enum::enum_name(value));
    } else if constexpr (std::is_arithmetic_v<T>) {
      Word(absl::StrCat(value));
    } else if constexpr (requires { value.ToString(); }) {
      Word(value.ToString());
    } else if constexpr (requires { *value; }) {
      Value(*value);
    } else {
      Word(ToString(value));
    }
  }

  template<typename T>
  void Value(const std::pair<const std::string, T>& option) {
    Label(option.first);
    if constexpr (requires { option.second.ToSQLString(); }) {
      if (!option.second.IsNull()) {
        Word("=");
        Word(option.second.ToSQLString());
      }
    } else if (option.second) {
      Word("=");
      Value(option.second);
    }
  }

  template<typename T, typename Print>
  void Each(const T& values, char separator, Print&& print) {
    bool is_first = true;
    for (const auto& value : values) {
      if (!std::exchange(is_first, false) && separator != 0) {
        _text.push_back(separator);
      }
      print(value);
    }
  }

  std::string Take() && { return std::move(_text); }

 private:
  std::string _text;
};

}  // namespace duckdb
