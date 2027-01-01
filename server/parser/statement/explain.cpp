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

#include "server/parser/statement/explain.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <string>
#include <vector>

namespace duckdb {

std::string ExplainStatement::OptionsToString() const {
  if (explain_type == ExplainType::EXPLAIN_SQL) {
    return "(SQL)";
  }
  std::vector<std::string> options;
  if (explain_type == ExplainType::EXPLAIN_ANALYZE) {
    options.emplace_back("ANALYZE");
  }
  if (!format.parts.costs) {
    options.emplace_back("COSTS OFF");
  }
  if (!format.parts.timing) {
    options.emplace_back("TIMING OFF");
  }
  if (!format.parts.summary) {
    options.emplace_back("SUMMARY OFF");
  }
  if (!format.IsDefault()) {
    options.push_back(
      absl::StrCat("FORMAT ", absl::AsciiStrToUpper(format.format)));
  }
  return options.empty() ? std::string{}
                         : absl::StrCat("(", absl::StrJoin(options, ", "), ")");
}

std::string ExplainStatement::ToString() const {
  const auto options = OptionsToString();
  return absl::StrCat("EXPLAIN ", options, options.empty() ? "" : " ",
                      stmt->ToString());
}

}  // namespace duckdb
