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

#include "iresearch/parser/statement/explain_statement.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

std::string ExplainStatement::OptionsToString() const {
  if (explain_type == ExplainType::EXPLAIN_SQL) {
    return "(SQL)";
  }
  const bool analyze = explain_type == ExplainType::EXPLAIN_ANALYZE;
  if (format == ProfilerPrintFormat::Default()) {
    return analyze ? "(ANALYZE)" : "";
  }
  return absl::StrCat(analyze ? "(ANALYZE, FORMAT " : "(FORMAT ",
                      absl::AsciiStrToUpper(format.ToString()), ")");
}

std::string ExplainStatement::ToString() const {
  const auto options = OptionsToString();
  return absl::StrCat("EXPLAIN ", options, options.empty() ? "" : " ",
                      stmt->ToString());
}

}  // namespace duckdb
