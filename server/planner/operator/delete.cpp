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

#include "server/planner/operator/delete.hpp"

#include "iresearch/utils/debug/assert.hpp"
#include "server/planner/relation/plan.hpp"

namespace duckdb {

std::vector<ColumnBinding> LogicalDelete::GetColumnBindings() {
  return BindingsOfReturned(
    return_chunk ? RowTypes().size() + returning_virtual_columns.size() : 1);
}

void LogicalDelete::ResolveTypes() {
  if (!return_chunk) {
    types = {LogicalType::BIGINT};
    return;
  }
  types = RowTypes();
  if (!returning_virtual_columns.empty()) {
    const auto virtual_columns = sdb::connector::VirtualColumnsOf(relation);
    for (const auto id : returning_virtual_columns) {
      const auto column = virtual_columns.find(id);
      SDB_ASSERT(column != virtual_columns.end());
      types.push_back(column->second.type);
    }
  }
  types = TypesOfReturned(std::move(types));
}

bool LogicalDelete::DropInputs(const std::vector<bool>& is_returned) {
  idx_t kept = 1;
  for (idx_t i = 0; i != return_columns.size(); ++i) {
    auto& column = return_columns[i];
    if (!is_returned[i]) {
      column = DConstants::INVALID_INDEX;
      continue;
    }
    expressions[kept] = std::move(expressions[column]);
    column = kept++;
  }
  expressions.erase(expressions.begin() + kept,
                    expressions.end() - passed.size());
  return true;
}

}  // namespace duckdb
