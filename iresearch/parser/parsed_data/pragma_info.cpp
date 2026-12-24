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

#include "iresearch/parser/parsed_data/pragma_info.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

std::unique_ptr<PragmaInfo> PragmaInfo::Copy() const {
  auto copy = std::make_unique<PragmaInfo>();
  copy->name = name;
  copy->parameters.reserve(parameters.size());
  for (const auto& parameter : parameters) {
    copy->parameters.push_back(parameter->Copy());
  }
  for (const auto& [option, value] : named_parameters) {
    copy->named_parameters.emplace(option, value->Copy());
  }
  return copy;
}

std::string PragmaInfo::ToString() const {
  std::vector<std::string> elements;
  elements.reserve(parameters.size() + named_parameters.size());
  for (const auto& [option, value] : named_parameters) {
    elements.push_back(
      absl::StrCat(SQLIdentifier::ToString(option), " = ", value->ToString()));
  }
  absl::c_sort(elements);
  elements.insert(elements.begin(), parameters.size(), {});
  for (size_t i = 0; i != parameters.size(); ++i) {
    elements[i] = parameters[i]->ToString();
  }
  return absl::StrCat("PRAGMA ", SQLIdentifier::ToString(name),
                      elements.empty() ? "" : "(",
                      absl::StrJoin(elements, ", "),
                      elements.empty() ? "" : ")", ";");
}

}  // namespace duckdb
