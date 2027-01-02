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

extern constexpr SystemView kSdbSpatialRefSys{.schema = "pg_catalog",
                                              .name = "spatial_ref_sys",
                                              .oid = kSpatialRefSysView,
                                              .rule = kSpatialRefSysRule,
                                              .sql = R"sql(SELECT
    srid,
    auth_name,
    srid AS auth_srid,
    wkt1 AS srtext,
    proj AS proj4text
FROM sdb_coordinate_systems()
WHERE auth_name <> 'OGC')sql"};

}  // namespace sdb::pg
