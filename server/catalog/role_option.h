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
#include <magic_enum/magic_enum.hpp>
#include <string_view>

namespace sdb::catalog {

enum class RoleOption : uint32_t {
  None = 0x0,
  Superuser = 0x1,
  Inherit = 0x2,
  CreateRole = 0x4,
  CreateDb = 0x8,
  Login = 0x10,
  Replication = 0x20,
  BypassRls = 0x40,
};

constexpr RoleOption operator|(RoleOption a, RoleOption b) noexcept {
  return static_cast<RoleOption>(static_cast<uint32_t>(a) |
                                 static_cast<uint32_t>(b));
}
constexpr RoleOption operator&(RoleOption a, RoleOption b) noexcept {
  return static_cast<RoleOption>(static_cast<uint32_t>(a) &
                                 static_cast<uint32_t>(b));
}
constexpr RoleOption operator~(RoleOption a) noexcept {
  return static_cast<RoleOption>(~static_cast<uint32_t>(a));
}
constexpr bool Has(RoleOption options, RoleOption option) noexcept {
  return (options & option) == option;
}

struct RoleOptionKeyword {
  RoleOption option;
  std::string_view keyword;
};

inline constexpr RoleOptionKeyword kRoleOptions[] = {
  {RoleOption::Superuser, "SUPERUSER"},
  {RoleOption::CreateDb, "CREATEDB"},
  {RoleOption::CreateRole, "CREATEROLE"},
  {RoleOption::Inherit, "INHERIT"},
  {RoleOption::Login, "LOGIN"},
  {RoleOption::Replication, "REPLICATION"},
  {RoleOption::BypassRls, "BYPASSRLS"},
};

}  // namespace sdb::catalog

template<>
struct magic_enum::customize::enum_range<sdb::catalog::RoleOption> {
  static constexpr bool is_flags = true;
};
