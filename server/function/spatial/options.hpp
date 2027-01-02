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

#include <absl/functional/function_ref.h>
#include <absl/strings/match.h>

#include <span>
#include <string_view>
#include <vector>

namespace duckdb {

template<typename T>
struct Choice {
  std::string_view name;
  T value;
  bool is_alias = false;
};

[[noreturn]] void ThrowNoChoice(std::string_view function,
                                std::string_view option, std::string_view value,
                                std::span<const std::string_view> names);

template<typename T>
T OneOf(std::string_view function, std::string_view option,
        std::string_view value, const std::vector<Choice<T>>& choices) {
  std::vector<std::string_view> names;
  for (const auto& choice : choices) {
    if (absl::EqualsIgnoreCase(value, choice.name)) {
      return choice.value;
    }
    if (!choice.is_alias) {
      names.push_back(choice.name);
    }
  }
  ThrowNoChoice(function, option, value, names);
}

using SetOption =
  absl::FunctionRef<bool(std::string_view name, std::string_view value)>;

void ForEachOption(std::string_view function, std::string_view options,
                   std::span<const std::string_view> known, SetOption set);

}  // namespace duckdb
