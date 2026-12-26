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

#include "iresearch/planner/operator/logical_delete.hpp"

#include "connector/relation_plan.hpp"
#include "iresearch/utils/assert.hpp"

namespace duckdb {

std::vector<ColumnBinding> LogicalDelete::GetColumnBindings() {
  return GenerateColumnBindings(table_index,
                                return_chunk ? returned.size() : 1);
}

void LogicalDelete::ResolveTypes() {
  if (!return_chunk) {
    types = {LogicalType::BIGINT};
    return;
  }
  const auto virtual_columns = sdb::connector::VirtualColumnsOf(relation);
  types.reserve(returned.size());
  for (const auto& column : returned) {
    const auto index = column.GetPrimaryIndex();
    types.push_back(column.IsVirtualColumn() ? virtual_columns.at(index).type
                                             : ColumnType(index));
  }
}

}  // namespace duckdb
