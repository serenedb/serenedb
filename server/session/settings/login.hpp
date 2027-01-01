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

#include <string_view>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/search_path.hpp"
#include "server/catalog/version.hpp"

namespace sdb {

struct LoginSetting {
  std::string_view name;
  std::string_view value;
};

std::vector<LoginSetting> LoginSettings(const catalog::CatalogVersion& stored,
                                        catalog::Oid role,
                                        catalog::Oid database);

catalog::SearchPathPtr LoginPath(const catalog::CatalogVersion& stored,
                                 catalog::Oid role, catalog::Oid database);

catalog::SearchPathPtr PathAt(duckdb::ClientContext& context,
                              catalog::Oid place);

}  // namespace sdb
