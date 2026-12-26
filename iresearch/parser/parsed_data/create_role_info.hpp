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
#include <optional>
#include <string>
#include <vector>

#include "catalog/role_option.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/role_spec.hpp"

namespace duckdb {

struct RoleAttributes {
  std::string ToString() const;

  sdb::catalog::RoleOption set = sdb::catalog::RoleOption::None;
  sdb::catalog::RoleOption clear = sdb::catalog::RoleOption::None;
  std::optional<int32_t> connection_limit;
  std::optional<timestamp_tz_t> valid_until;
  std::optional<std::string> password;
  bool null_password = false;
};

struct CreateRoleInfo final
  : CreateInfoOf<CreateRoleInfo, sdb::catalog::Kind::Role> {
  std::string ToString() const final;

  RoleAttributes attributes;
  std::vector<RoleSpec> in_roles;
  std::vector<RoleSpec> members;
  std::vector<RoleSpec> admins;
};

}  // namespace duckdb
