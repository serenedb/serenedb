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

#include <iresearch/catalog/catalog_entry/role_entry.hpp>
#include <string>
#include <string_view>

namespace sdb::catalog {

using RoleOption = duckdb::RoleOption;
using duckdb::HasOption;

void RequireUnreservedRoleName(const duckdb::Identifier& name);
std::string StoredPassword(duckdb::ClientContext& context,
                           std::string_view role, std::string_view password);
duckdb::idx_t GrantorOfMembership(duckdb::ClientContext& context);

}  // namespace sdb::catalog
