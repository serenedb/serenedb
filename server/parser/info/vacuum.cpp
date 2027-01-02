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

#include "server/parser/info/vacuum.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/name/quoting.hpp"

namespace duckdb {

std::string VacuumMaintenanceOption(VacuumMaintenance maintenance,
                                    VacuumScope scope) {
  return absl::AsciiStrToLower(absl::StrCat(magic_enum::enum_name(maintenance),
                                            "_", magic_enum::enum_name(scope)));
}

std::string VacuumInfo::ToString() const {
  auto sql = std::string{options.vacuum ? "VACUUM" : "ANALYZE"};
  if (options.maintenance != VacuumMaintenance::NONE) {
    absl::StrAppend(&sql, " (",
                    VacuumMaintenanceOption(options.maintenance, options.scope),
                    ")");
  } else if (options.vacuum && options.analyze) {
    absl::StrAppend(&sql, " ANALYZE");
  }
  std::string_view separator = " ";
  for (const auto& target : targets) {
    absl::StrAppend(&sql, std::exchange(separator, ", "),
                    target.name.ToString());
    if (!target.columns.empty()) {
      absl::StrAppend(
        &sql, " (",
        absl::StrJoin(target.columns, ", ", SQLIdentifierFormatter{}), ")");
    }
  }
  return absl::StrCat(sql, ";");
}

}  // namespace duckdb
