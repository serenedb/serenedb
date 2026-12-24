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

#include <absl/algorithm/container.h>

#include <ranges>
#include <span>

#include "catalog/definition.h"
#include "catalog/oid.h"
#include "connector/column_id.h"

namespace sdb::connector {

inline auto RowColumns(const catalog::TableDefinition& table) {
  return table.columns | std::views::filter([](const catalog::Column& column) {
           return column.content != catalog::Column::Content::Virtual;
         });
}

inline const catalog::Column* FindColumn(const catalog::TableDefinition& table,
                                         ColumnId storage) noexcept {
  const auto it =
    absl::c_find_if(table.columns, [&](const catalog::Column& column) {
      return column.storage == storage;
    });
  return it == table.columns.end() ? nullptr : &*it;
}

inline const catalog::Column* ColumnOf(const catalog::TableDefinition& table,
                                       catalog::Oid oid) noexcept {
  const auto it = absl::c_find_if(
    table.columns,
    [&](const catalog::Column& column) { return column.oid == oid; });
  return it == table.columns.end() ? nullptr : &*it;
}

inline const catalog::Constraint* PrimaryKeyOf(
  const catalog::TableDefinition& table) noexcept {
  const auto it = absl::c_find_if(
    table.constraints, [](const catalog::Constraint& constraint) {
      return constraint.type == catalog::Constraint::Type::Primary;
    });
  return it == table.constraints.end() ? nullptr : &*it;
}

inline bool IsNotNull(std::span<const catalog::Constraint> constraints,
                      catalog::Oid column) noexcept {
  using Type = catalog::Constraint::Type;
  return absl::c_any_of(constraints, [&](const catalog::Constraint& c) {
    return (c.type == Type::NotNull || c.type == Type::Primary) &&
           absl::c_linear_search(c.columns, column);
  });
}

}  // namespace sdb::connector
