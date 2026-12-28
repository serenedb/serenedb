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

#include "iresearch/function/pragma/show_queries.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/substitute.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::string ShowTablesQuery(std::string_view place, std::string_view schema) {
  auto where =
    place.empty()
      ? std::string{"in_search_path(database_name, schema_name)"}
      : absl::StrCat("database_name = ", SQLString::ToString(place));
  if (!schema.empty()) {
    absl::StrAppend(&where,
                    " AND schema_name = ", SQLString::ToString(schema));
  }
  return absl::Substitute(
    "SELECT table_name AS name FROM pg_catalog.sdb_tables WHERE $0 "
    "UNION ALL SELECT view_name FROM pg_catalog.sdb_views WHERE $0 "
    "ORDER BY name",
    where);
}

}  // namespace duckdb
