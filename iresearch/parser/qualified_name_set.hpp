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

#include <cstdint>

#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

struct QualifiedColumnHashFunction {
  uint64_t operator()(const QualifiedColumnName& name) const {
    return name.column.Hash();
  }
};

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
  irs::containers::NodeHashSet<QualifiedColumnName, QualifiedColumnHashFunction,
                               QualifiedColumnEquality>;

template<typename T>
using qualified_name_map_t = irs::containers::NodeHashMap<QualifiedName, T>;

template<typename T>
using qualified_column_map_t =
  irs::containers::NodeHashMap<QualifiedColumnName, T,
                               QualifiedColumnHashFunction,
                               QualifiedColumnEquality>;

}  // namespace duckdb
