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

#include "iresearch/parser/tableref/basetableref.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

std::string BaseTableRef::ToString() const {
  return absl::StrCat(qualified_name.ToString(),
                      AliasToString(column_name_alias), at_clause ? " " : "",
                      at_clause ? at_clause->ToString() : std::string{},
                      SampleToString());
}

bool BaseTableRef::Equals(const TableRef& other_ref) const {
  if (!TableRef::Equals(other_ref)) {
    return false;
  }
  const auto& other = other_ref.Cast<BaseTableRef>();
  return qualified_name == other.qualified_name &&
         column_name_alias == other.column_name_alias &&
         AtClause::Equals(at_clause.get(), other.at_clause.get());
}

std::unique_ptr<TableRef> BaseTableRef::Copy() {
  auto copy = std::make_unique<BaseTableRef>(qualified_name);
  copy->reference = reference;
  copy->seen = seen;
  copy->of_caller = of_caller;
  copy->column_name_alias = column_name_alias;
  copy->at_clause = at_clause ? at_clause->Copy() : nullptr;
  CopyProperties(*copy);
  return copy;
}

}  // namespace duckdb
