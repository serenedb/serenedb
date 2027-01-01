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

#include "server/parser/info/object_name.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>
#include <cstdint>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <utility>

#include "iresearch/utils/string/util.hpp"

namespace duckdb {

ObjectType ObjectTypeOf(sdb::catalog::Kind kind) noexcept {
  static constexpr auto kTypes = [] {
    std::array<ObjectType, std::numeric_limits<uint8_t>::max() + 1> types;
    types.fill(ObjectType::Table);
    for (const auto type :
         std::views::reverse(magic_enum::enum_values<ObjectType>())) {
      types[std::to_underlying(KindOf(type))] = type;
    }
    return types;
  }();
  return kTypes[std::to_underlying(kind)];
}

std::string ObjectName::ToString() const {
  auto text = name.ToString();
  if (arguments) {
    absl::StrAppend(&text, "(",
                    absl::StrJoin(*arguments, ", ", ToStringFormatter{}), ")");
  }
  return text;
}

std::string ToString(const std::vector<ObjectName>& objects) {
  return absl::StrJoin(objects, ", ", ToStringFormatter{});
}

}  // namespace duckdb
