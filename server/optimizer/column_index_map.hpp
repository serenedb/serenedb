////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/hash/hash.h>

#include <cstddef>

#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

struct ColumnIndexHashFunction {
  size_t operator()(const ColumnIndex& index) const {
    size_t result = index.HasPrimaryIndex()
                      ? absl::HashOf(index.GetPrimaryIndex())
                      : absl::HashOf(index.GetFieldName());
    for (auto& child : index.GetChildIndexes()) {
      result = absl::HashOf(result, (*this)(child));
    }
    return result;
  }
};

template<typename T>
using column_index_map =
  irs::containers::FlatHashMap<ColumnIndex, T, ColumnIndexHashFunction>;

using column_index_set =
  irs::containers::FlatHashSet<ColumnIndex, ColumnIndexHashFunction>;

}  // namespace duckdb
