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

#include <absl/hash/hash.h>

#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/parser/qualified_name.hpp"

namespace duckdb {

//! A column written without its table, or with only a part of the table's name,
//! is the same column, so the hash takes the column's name alone
template<typename H>
H AbslHashValue(H state, const QualifiedColumnName& name) {
  return H::combine(std::move(state), name.column);
}

struct QualifiedColumnEquality {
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
  irs::containers::FlatHashSet<QualifiedColumnName,
                               absl::Hash<QualifiedColumnName>,
                               QualifiedColumnEquality>;

template<typename T>
using qualified_column_map_t =
  irs::containers::FlatHashMap<QualifiedColumnName, T,
                               absl::Hash<QualifiedColumnName>,
                               QualifiedColumnEquality>;

}  // namespace duckdb
