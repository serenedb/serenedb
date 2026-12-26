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

#include <string_view>

#include "pg/catalog/views/system_views.hpp"

namespace sdb::pg {

extern constexpr std::string_view kInfoForeignServerOptions =
  R"sql(SELECT foreign_server_catalog,
       foreign_server_name,
       option_name,
       CAST(
         CASE WHEN (SELECT rolsuper FROM pg_authid WHERE rolname = current_user)
           THEN option_value
           ELSE null END
         AS character_data) AS option_value
FROM (SELECT foreign_server_catalog,
             foreign_server_name,
             CAST((pg_options_to_table(s.srvoptions)).option_name AS sql_identifier) AS option_name,
             (pg_options_to_table(s.srvoptions)).option_value AS option_value
      FROM information_schema._pg_foreign_servers s) o)sql";

}  // namespace sdb::pg
