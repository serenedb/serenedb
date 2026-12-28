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

#include <optional>
#include <string>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/create_role_info.hpp"
#include "iresearch/parser/role_spec.hpp"

namespace duckdb {

struct AlterRoleInfo final : AlterInfoOf<AlterRoleInfo, AlterType::Role> {
  std::string ToString() const final;

  RoleSpec role;
  RoleAttributes attributes;
};

struct SettingChange {
  std::string ToString() const;

  std::string name;
  std::optional<std::string> value;
  bool from_current = false;
};

struct AlterSettingsInfo final
  : AlterInfoOf<AlterSettingsInfo, AlterType::Settings> {
  std::string ToString() const final;

  bool all_roles = false;
  bool reset_all = false;
  RoleSpec role;
  Identifier database;
  std::vector<SettingChange> changes;
};

struct MembershipInfo final
  : AlterInfoOf<MembershipInfo, AlterType::Membership> {
  std::string ToString() const final;

  bool revoke = false;
  std::vector<RoleSpec> roles;
  std::vector<RoleSpec> members;
  RoleSpec granted_by;
  std::optional<bool> admin_option;
  std::optional<bool> inherit_option;
  std::optional<bool> set_option;
  bool cascade = false;
  bool group = false;
};

struct AlterOwnedInfo final : AlterInfoOf<AlterOwnedInfo, AlterType::Owned> {
  std::string ToString() const final;

  bool cascade = false;
  std::vector<RoleSpec> roles;
  std::optional<RoleSpec> new_owner;
};

}  // namespace duckdb
