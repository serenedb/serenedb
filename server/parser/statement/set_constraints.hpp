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

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <string>
#include <vector>

#include "iresearch/utils/string/util.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/parser/statement/statement_of.hpp"

namespace duckdb {

class SetConstraintsStatement final
  : public StatementOf<SetConstraintsStatement,
                       StatementType::SET_CONSTRAINTS_STATEMENT> {
 public:
  std::string ToString() const final {
    return absl::StrCat(
      "SET CONSTRAINTS ",
      names.empty() ? "ALL" : absl::StrJoin(names, ", ", ToStringFormatter{}),
      deferred ? " DEFERRED;" : " IMMEDIATE;");
  }

  std::vector<QualifiedName> names;
  bool deferred = false;
};

}  // namespace duckdb
