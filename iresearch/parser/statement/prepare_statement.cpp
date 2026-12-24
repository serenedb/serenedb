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

#include "iresearch/parser/statement/prepare_statement.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <vector>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/string_util.hpp"

namespace duckdb {

std::string PrepareStatement::ToString() const {
  std::vector<const LogicalType*> hints;
  hints.reserve(parameter_type_hints.size());
  for (size_t position = 1;; ++position) {
    const auto hint =
      parameter_type_hints.find(absl::AlphaNum{position}.Piece());
    if (hint == parameter_type_hints.end()) {
      break;
    }
    hints.push_back(&hint->second);
  }
  return absl::StrCat("PREPARE ", SQLIdentifier::ToString(name),
                      hints.empty() ? "" : "(",
                      absl::StrJoin(hints, ", ", ToStringFormatter{}),
                      hints.empty() ? "" : ")", " AS ", statement->ToString());
}

}  // namespace duckdb
