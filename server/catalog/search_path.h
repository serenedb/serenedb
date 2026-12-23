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

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::catalog {

inline constexpr std::string_view kTemporarySchema = "pg_temp";
inline constexpr std::string_view kPublicSchema = "public";
inline constexpr std::string_view kUserSchema = "$user";

struct PathEntry {
  enum class Type : uint8_t {
    Schema,
    User,
    Temporary,
  };

  bool operator==(const PathEntry&) const = default;

  std::string place;
  std::string schema;
  Type type = Type::Schema;
};

struct SearchPath {
  bool operator==(const SearchPath&) const = default;

  std::vector<PathEntry> entries;
};

using SearchPathPtr = std::shared_ptr<const SearchPath>;

SearchPath ParseSearchPath(std::string_view text);
std::string ToString(const SearchPath& path);

bool SessionObjectsFirst(const SearchPath& path) noexcept;

}  // namespace sdb::catalog
