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

#include <string>
#include <string_view>
#include <vector>

#include "catalog/privileges.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/object_name.hpp"
#include "iresearch/parser/role_spec.hpp"

namespace duckdb {

struct ColumnRights {
  Identifier column;
  sdb::catalog::AclMode rights = sdb::catalog::AclMode::NoRights;
};

struct ParsedGrant {
  std::string ToString(std::string_view on, const RoleSpec& granted_by) const;

  sdb::catalog::AclMode rights = sdb::catalog::AclMode::NoRights;
  std::vector<ColumnRights> columns;
  std::vector<RoleSpec> grantees;
  bool all = false;
  bool revoke = false;
  bool grant_option = false;
  bool cascade = false;
};

struct GrantInfo final : AlterInfoOf<GrantInfo, AlterType::Grant> {
  std::string ToString() const final;

  ObjectType type = ObjectType::Table;
  bool all_in_schema = false;
  std::vector<ObjectName> objects;
  ParsedGrant grant;
  RoleSpec granted_by;
};

struct DefaultPrivilegesInfo final
  : AlterInfoOf<DefaultPrivilegesInfo, AlterType::DefaultPrivileges> {
  std::string ToString() const final;

  ObjectType type = ObjectType::Table;
  std::vector<RoleSpec> roles;
  std::vector<QualifiedName> schemas;
  ParsedGrant grant;
};

}  // namespace duckdb
