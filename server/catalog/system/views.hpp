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

#include "iresearch/utils/constants.hpp"
#include <string_view>

#include "server/catalog/system/oids.hpp"

namespace sdb::pg {

struct SystemView {
  std::string_view schema;
  std::string_view name;
  duckdb::idx_t oid;
  int32_t row_type;
  int32_t row_array_type;
  duckdb::idx_t rule;
  bool superuser_only;
  std::string_view options;
  std::string_view sql;
};

struct SystemViewSql {
  std::string_view schema;
  std::string_view name;
  std::string_view sql;
};

inline constexpr SystemView kExternalViews[] = {
#include "server/catalog/system/generated/system_views.gen.inc"
};

#include "server/catalog/system/generated/view_declarations.gen.inc"

}  // namespace sdb::pg
