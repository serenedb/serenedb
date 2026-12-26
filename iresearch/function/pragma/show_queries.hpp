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
#include <string_view>

namespace duckdb {

inline constexpr std::string_view kShowDatabases =
  "SELECT database_name FROM pg_catalog.sdb_databases() "
  "WHERE NOT internal ORDER BY database_name";

inline constexpr std::string_view kShowSchemas =
  "SELECT s.database_name, s.schema_name, "
  "coalesce(s.schema_name = current_schema() "
  "AND s.database_name = current_database(), false) AS \"current\" "
  "FROM pg_catalog.sdb_schemas() s "
  "JOIN pg_catalog.sdb_databases() d USING (database_oid) "
  "WHERE NOT d.internal ORDER BY ALL";

inline constexpr std::string_view kShowVariables =
  "SELECT * FROM pg_catalog.sdb_variables() ORDER BY name";

inline constexpr std::string_view kShowAllTables = R"(
WITH relations AS (
  SELECT database_name, schema_name, table_name, temporary
  FROM pg_catalog.sdb_tables
  UNION ALL
  SELECT database_name, schema_name, view_name, temporary
  FROM pg_catalog.sdb_views
)
SELECT r.database_name AS database, r.schema_name AS schema,
       r.table_name AS name,
       coalesce(list(c.column_name ORDER BY c.column_index)
                  FILTER (WHERE c.column_name IS NOT NULL), []) AS column_names,
       coalesce(list(c.data_type ORDER BY c.column_index)
                  FILTER (WHERE c.data_type IS NOT NULL), []) AS column_types,
       first(r.temporary) AS temporary
FROM relations r
LEFT JOIN pg_catalog.sdb_columns c
  USING (database_name, schema_name, table_name)
GROUP BY ALL ORDER BY ALL)";

std::string ShowTablesQuery(std::string_view place = {},
                            std::string_view schema = {});

}  // namespace duckdb
