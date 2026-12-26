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

#include <absl/strings/ascii.h>

#include <algorithm>
#include <array>
#include <magic_enum/magic_enum.hpp>
#include <string_view>

#include "iresearch/utils/assert.hpp"

namespace irs {

template<typename E>
constexpr std::string_view SnakeCaseName(E value) {
  static constexpr auto kNames = [] {
    constexpr auto names = magic_enum::enum_names<E>();
    constexpr auto width =
      2 * std::ranges::max(names, {}, &std::string_view::size).size();
    struct Name {
      size_t size = 0;
      std::array<char, width> data{};
    };
    std::array<Name, names.size()> result{};
    for (size_t i = 0; i != names.size(); ++i) {
      auto& [size, data] = result[i];
      for (char c : names[i]) {
        if (absl::ascii_isupper(c)) {
          if (size != 0) {
            data[size++] = '_';
          }
          c += 'a' - 'A';
        }
        data[size++] = c;
      }
    }
    return result;
  }();
  const auto index = magic_enum::enum_index(value);
  SDB_ASSERT(index);
  const auto& [size, data] = kNames[*index];
  return {data.data(), size};
}

}  // namespace irs
