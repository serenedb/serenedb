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
#include <vector>

#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/privileges.hpp"
#include "server/catalog/rights/role_graph.hpp"
#include "server/catalog/statement/change.hpp"

namespace sdb::catalog {

struct ColumnGrant {
  std::string column;
  AclMode rights = AclMode::NoRights;
};

struct GrantRequest {
  AclMode rights = AclMode::NoRights;
  std::vector<ColumnGrant> columns;
  std::vector<Oid> grantees;
  bool all = false;
  bool revoke = false;
  bool grant_option = false;
  bool cascade = false;
};

void ChangeGrants(Change& change, const Object& object,
                  const GrantRequest& request, const RoleAccess& grantor);

const Object& GrantsOfWrapper(Change& change, const Object& wrapper);

struct DefaultGrantRequest {
  Oid database = 0;
  Oid role = 0;
  Oid schema = 0;
  Kind objects = Kind::None;
};

void ChangeDefaultGrants(Change& change, const DefaultGrantRequest& of,
                         const GrantRequest& request);

void RevokeAll(Change& change, const Object& object, Oid role);

}  // namespace sdb::catalog
