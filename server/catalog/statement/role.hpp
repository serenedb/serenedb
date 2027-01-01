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
#include <span>
#include <string>
#include <vector>

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/parser/info/create_role.hpp"

namespace sdb::catalog {

enum class RoleUse : uint8_t {
  Alter,
  Rename,
  Drop,
  Members,
  Grant,
  Revoke,
};

[[noreturn]] void ThrowRoleDropped(Oid role);
[[noreturn]] void ThrowMemberOf(std::string_view role, std::string_view member);

void CheckAdminOf(const Change& change, const Object& role, RoleUse use);
void CheckNotReserved(const Object& role, std::string_view detail);

void CheckNewRole(const Change& change, RoleOption options);
void CheckAlterRole(const Change& change, const Object& role,
                    const duckdb::RoleAttributes& attributes);
RoleDefinition WithAttributes(RoleDefinition role,
                              const duckdb::RoleAttributes& attributes);
void RenameRole(Change& change, const Object& role, std::string new_name,
                Oid session_role, Oid current_role);
void DropRoles(Change& change, std::span<const Object* const> roles,
               Oid session_role, Oid current_role);

struct MembershipChange {
  const Object& role;
  const Object& member;
  Oid grantor = 0;
  std::optional<bool> admin;
  std::optional<bool> inherit;
  std::optional<bool> set;
  bool revoke = false;
  bool cascade = false;
};

Oid GrantorOfMembership(const Change& change, const Object& role,
                        const Object* granted_by, bool revoke);
void ChangeMembership(Change& change, const MembershipChange& membership);

struct SettingText {
  std::string name;
  std::string value;
};

struct SettingsChange {
  Oid database = 0;
  Oid role = 0;
  std::vector<SettingText> set;
  std::vector<std::string> reset;
};

const SettingDefinition* SettingsOf(const Change& change, Oid database,
                                    Oid role);
void ChangeSettings(Change& change, const SettingsChange& settings);

void ReassignOwned(Change& change, std::span<const Oid> roles,
                   const Object& new_owner, Oid database);
void DropOwned(Change& change, std::span<const Oid> roles, Oid database,
               bool cascade);

}  // namespace sdb::catalog
