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

#include <vector>

#include "iresearch/types/name/identifier.hpp"

namespace duckdb {

enum class RoleSpecType : uint8_t {
  NAME,
  CURRENT_ROLE,
  CURRENT_USER,
  SESSION_USER,
};

struct RoleSpec {
  RoleSpecType type = RoleSpecType::NAME;
  Identifier name;

  RoleSpec() = default;
  explicit RoleSpec(Identifier name_p) : name(std::move(name_p)) {}
  explicit RoleSpec(RoleSpecType type_p) : type(type_p) {}

  bool empty() const {  // NOLINT: match std::string interface
    return type == RoleSpecType::NAME && name.empty();
  }
  bool IsPublic() const {
    return type == RoleSpecType::NAME && name.GetIdentifierName() == "public";
  }
  std::string ToString() const;
  static std::string ToString(const std::vector<RoleSpec>& roles);
};

}  // namespace duckdb
