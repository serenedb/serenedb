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
#include <absl/hash/hash.h>

#include <cstddef>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

//! For tables where a column written without its table, or with only a part of
//! the table's name, is the same column
struct QualifiedColumnsAlike {
  size_t operator()(const QualifiedColumnName& name) const {
    return absl::HashOf(name.column);
  }
  bool operator()(const QualifiedColumnName& a,
                  const QualifiedColumnName& b) const {
    return a.column == b.column &&
           (a.table.name.empty() || b.table.name.empty() ||
            (a.table.name == b.table.name &&
             (a.table.schema.empty() || b.table.schema.empty() ||
              a.table.schema == b.table.schema) &&
             (a.table.place.empty() || b.table.place.empty() ||
              a.table.place == b.table.place)));
  }
};

using qualified_column_set_t =
  irs::containers::FlatHashSet<QualifiedColumnName, QualifiedColumnsAlike,
                               QualifiedColumnsAlike>;

template<typename T>
using qualified_column_map_t =
  irs::containers::FlatHashMap<QualifiedColumnName, T, QualifiedColumnsAlike,
                               QualifiedColumnsAlike>;

//! What tables of columns that are equal, in any order, have in common
inline size_t HashColumns(const qualified_column_set_t& columns) {
  return absl::c_accumulate(columns, size_t{0},
                            [](size_t sum, const QualifiedColumnName& name) {
                              return sum + QualifiedColumnsAlike{}(name);
                            });
}

template<typename T>
size_t HashColumns(const qualified_column_map_t<T>& columns) {
  return absl::c_accumulate(columns, size_t{0},
                            [](size_t sum, const auto& entry) {
                              const auto& [name, value] = entry;
                              return sum + absl::HashOf(name.column, value);
                            });
}

}  // namespace duckdb
