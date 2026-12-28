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
#include <absl/container/inlined_vector.h>

#include <ranges>
#include <span>

#include "server/catalog/column_id.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::connector {

inline auto RowColumns(const catalog::TableDefinition& table) {
  return table.columns | std::views::filter([](const catalog::Column& column) {
           return column.content != catalog::Column::Content::Virtual;
         });
}

inline const catalog::Column* FindColumn(const catalog::TableDefinition& table,
                                         ColumnId storage) noexcept {
  const auto it = absl::c_find_if(
    table.columns,
    [&](const catalog::Column& column) { return column.storage == storage; });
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

constexpr bool ForbidsNull(const catalog::Constraint& constraint) noexcept {
  return constraint.type == catalog::Constraint::Type::NotNull ||
         constraint.type == catalog::Constraint::Type::Primary;
}

inline bool IsNotNull(std::span<const catalog::Constraint> constraints,
                      catalog::Oid column) noexcept {
  return absl::c_any_of(constraints, [&](const catalog::Constraint& each) {
    return ForbidsNull(each) && absl::c_linear_search(each.columns, column);
  });
}

class NotNullColumns final {
 public:
  NotNullColumns() = default;
  explicit NotNullColumns(std::span<const catalog::Constraint> constraints) {
    Load(constraints);
  }

  void Load(std::span<const catalog::Constraint> constraints) {
    _columns.clear();
    for (const auto& constraint : constraints) {
      if (ForbidsNull(constraint)) {
        _columns.insert(_columns.end(), constraint.columns.begin(),
                        constraint.columns.end());
      }
    }
    absl::c_sort(_columns);
  }

  bool Has(catalog::Oid column) const noexcept {
    return absl::c_binary_search(_columns, column);
  }

 private:
  absl::InlinedVector<catalog::Oid, 8> _columns;
};

}  // namespace sdb::connector
