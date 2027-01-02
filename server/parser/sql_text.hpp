////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <absl/strings/str_cat.h>

#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/name/quoting.hpp"

//! What the generated ToString of a statement calls for its members
namespace duckdb::sql_text {

template<typename T>
bool IsThere(const T& member) {
  if constexpr (requires { static_cast<bool>(member); }) {
    return static_cast<bool>(member);
  } else {
    return !member.empty();
  }
}

inline bool IsTrue(const std::optional<bool>& flag) { return *flag; }

template<typename T, typename Each>
void AppendList(std::string& sql, const T& list, Each&& each) {
  std::string_view separator;
  for (const auto& entry : list) {
    sql.append(std::exchange(separator, ", "));
    each(entry);
  }
}

template<typename T>
void Append(std::string& sql, const T& member) {
  if constexpr (std::is_same_v<T, Identifier>) {
    SQLIdentifierFormatter{}(&sql, member);
  } else if constexpr (std::is_enum_v<T>) {
    sql.append(magic_enum::enum_name(member));
  } else if constexpr (std::is_arithmetic_v<T>) {
    absl::StrAppend(&sql, member);
  } else if constexpr (requires { member.ToString(); }) {
    sql.append(member.ToString());
  } else if constexpr (requires { *member; }) {
    Append(sql, *member);
  } else if constexpr (requires { ToString(member); }) {
    sql.append(ToString(member));
  } else {
    static_assert(!std::is_convertible_v<T, std::string_view>,
                  "a text needs a format that says how it is quoted");
    AppendList(sql, member, [&](const auto& entry) { Append(sql, entry); });
  }
}

template<typename Formatter, typename T>
void AppendText(std::string& sql, const T& member) {
  if constexpr (std::is_convertible_v<T, std::string_view>) {
    Formatter{}(&sql, member);
  } else {
    AppendList(sql, member,
               [&](const auto& entry) { Formatter{}(&sql, entry); });
  }
}

}  // namespace duckdb::sql_text
