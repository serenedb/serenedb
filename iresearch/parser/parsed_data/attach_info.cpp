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

#include "iresearch/parser/parsed_data/attach_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::string AttachInfo::ToString() const {
  auto sql = absl::StrCat(
    "ATTACH ",
    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT    ? "IF NOT EXISTS "
    : on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? "OR REPLACE "
                                                           : "",
    path->ToString(), " AS ", SQLIdentifier::ToString(name));
  if (!options.empty()) {
    absl::StrAppend(&sql, " (",
                    absl::StrJoin(options, ", ",
                                  [](std::string* out, const auto& option) {
                                    absl::StrAppend(
                                      out, SQLLabel::ToString(option.first),
                                      option.second ? " " : "",
                                      option.second ? option.second->ToString()
                                                    : std::string{});
                                  }),
                    ")");
  }
  return absl::StrCat(sql, ";");
}

std::string DetachInfo::ToString() const {
  return absl::StrCat("DETACH ", if_exists ? "DATABASE IF EXISTS " : "",
                      SQLIdentifier::ToString(name), ";");
}

}  // namespace duckdb
