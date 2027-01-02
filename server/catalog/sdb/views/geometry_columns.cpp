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

#include "server/catalog/system/views.hpp"

namespace sdb::pg {

extern constexpr SystemView kSdbGeometryColumns{.schema = "pg_catalog",
                                                .name = "geometry_columns",
                                                .oid = kGeometryColumnsView,
                                                .rule = kGeometryColumnsRule,
                                                .sql = R"sql(SELECT
    current_database() AS f_table_catalog,
    n.nspname AS f_table_schema,
    c.relname AS f_table_name,
    a.attname AS f_geometry_column,
    coalesce(postgis_typmod_dims(a.atttypmod), 2) AS coord_dimension,
    postgis_typmod_srid(a.atttypmod) AS srid,
    replace(replace(upper(postgis_typmod_type(a.atttypmod)), 'ZM', ''), 'Z', '') AS type
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'v', 'm', 'f', 'p')
  AND a.attnum > 0
  AND NOT a.attisdropped
  AND a.atttypid = 'pg_catalog.geometry'::regtype
  AND has_table_privilege(c.oid, 'SELECT'))sql"};

}  // namespace sdb::pg
