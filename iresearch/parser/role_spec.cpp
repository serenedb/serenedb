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

#include "iresearch/parser/role_spec.hpp"

#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::string RoleSpec::ToString() const {
  switch (type) {
    case RoleSpecType::CURRENT_ROLE:
      return "CURRENT_ROLE";
    case RoleSpecType::CURRENT_USER:
      return "CURRENT_USER";
    case RoleSpecType::SESSION_USER:
      return "SESSION_USER";
    case RoleSpecType::NAME:
      break;
  }
  if (IsPublic()) {
    return "PUBLIC";
  }
  const auto& text = name.GetIdentifierName();
  return text == "current_role" || text == "current_user" ||
             text == "session_user"
           ? SQLQuotedIdentifier::ToString(text)
           : SQLIdentifier::ToString(text);
}

std::string RoleSpec::ToString(const std::vector<RoleSpec>& roles) {
  return absl::StrJoin(roles, ", ",
                       [](std::string* out, const RoleSpec& role) {
                         out->append(role.ToString());
                       });
}

}  // namespace duckdb
