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

#include "server/planner/operator/update.hpp"

namespace duckdb {

std::vector<ColumnBinding> LogicalUpdate::GetColumnBindings() {
  return BindingsOfReturned(
    return_chunk ? RowTypes().size() * (capture_old_rows ? 2 : 1) : 1);
}

void LogicalUpdate::ResolveTypes() {
  if (!return_chunk) {
    types = {LogicalType::BIGINT};
    return;
  }
  types = RowTypes();
  if (capture_old_rows) {
    const auto columns = types.size();
    types.reserve(2 * columns);
    for (idx_t i = 0; i < columns; ++i) {
      types.push_back(types[i]);
    }
  }
  types = TypesOfReturned(std::move(types));
}

bool LogicalUpdate::DropInputs(const std::vector<bool>& is_returned) {
  if (update_is_del_and_insert) {
    return false;
  }
  auto kept = update_column_count;
  for (auto i = kept; i != columns.size(); ++i) {
    if (is_returned[columns[i].index]) {
      columns[kept] = columns[i];
      expressions[kept++] = std::move(expressions[i]);
    }
  }
  expressions.erase(expressions.begin() + kept,
                    expressions.begin() + columns.size());
  columns.erase(columns.begin() + kept, columns.end());
  return true;
}

}  // namespace duckdb
