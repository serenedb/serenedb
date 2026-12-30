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

#include "server/parser/statement/execute.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/entries_by_key.hpp"

namespace duckdb {

ExecuteStatement::ExecuteStatement(const ExecuteStatement& other)
  : StatementOf{other}, name{other.name}, bound_values{other.bound_values} {
  named_values.reserve(other.named_values.size());
  for (const auto& [parameter, value] : other.named_values) {
    named_values.emplace(parameter, value->Copy());
  }
}

std::string ExecuteStatement::ToString() const {
  auto text = absl::StrCat("EXECUTE ", SQLIdentifier::ToString(name));
  std::string_view separator = "(";
  const auto add = [&](const Identifier& parameter, std::string_view value) {
    absl::StrAppend(&text, separator, SQLLabel::ToString(parameter),
                    " := ", value);
    separator = ", ";
  };
  for (const auto* entry : irs::containers::EntriesByKey(named_values)) {
    add(entry->first, entry->second->ToString());
  }
  for (const auto* entry : irs::containers::EntriesByKey(bound_values)) {
    add(entry->first, entry->second.GetValue().ToSQLString());
  }
  absl::StrAppend(&text, separator == "(" ? "" : ")", ";");
  return text;
}

}  // namespace duckdb
