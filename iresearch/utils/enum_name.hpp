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

#include <magic_enum/magic_enum.hpp>
#include <string_view>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

template<typename E>
std::string_view SnakeCaseName(E value) {
  static const auto kNames = [] {
    containers::TrackedStrings names{GlobalAccount()};
    names.reserve(magic_enum::enum_count<E>());
    for (const std::string_view name : magic_enum::enum_names<E>()) {
      containers::OwnedString snake{names.get_allocator()};
      for (const auto c : name) {
        if (absl::ascii_isupper(c) && !snake.empty()) {
          snake.push_back('_');
        }
        snake.push_back(absl::ascii_tolower(c));
      }
      names.push_back(std::move(snake));
    }
    return names;
  }();
  const auto index = magic_enum::enum_index(value);
  SDB_ASSERT(index);
  return kNames[*index].AsView();
}

}  // namespace irs
