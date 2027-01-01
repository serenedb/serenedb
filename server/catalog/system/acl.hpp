////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <string_view>

#include "iresearch/utils/error/sql_error.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/view.hpp"

namespace sdb::pg {

void AppendAcl(std::string& out, const catalog::Grant& grant,
               const catalog::CatalogView& view);

std::optional<irs::pg::SqlErrorData> ParseAcl(std::string_view text,
                                              const catalog::CatalogView& view,
                                              bool oids, catalog::Grant& grant);

inline constexpr catalog::Grant kPublicSelect{
  catalog::kPublic, catalog::kBootstrapRole, catalog::AclMode::Select};

std::optional<std::span<const catalog::Grant>> GrantsOf(
  const catalog::Object& object);
std::optional<std::span<const catalog::Grant>> GrantsOf(
  const catalog::Object& object, catalog::Oid part);

}  // namespace sdb::pg
