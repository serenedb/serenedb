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

#include <queue>

#include "iresearch/types/column_index.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

struct ColumnIndexHashFunction {
  uint64_t operator()(const ColumnIndex& index) const {
    auto index_hasher = std::hash<idx_t>();
    auto field_hasher = std::hash<std::string>();
    std::queue<std::reference_wrapper<const ColumnIndex>> to_hash;

    hash_t result = 0;
    to_hash.push(std::ref(index));
    while (!to_hash.empty()) {
      auto& current = to_hash.front();
      auto& children = current.get().GetChildIndexes();
      for (auto& child : children) {
        to_hash.emplace(child);
      }

      if (current.get().HasPrimaryIndex()) {
        result ^= index_hasher(current.get().GetPrimaryIndex());
      } else {
        result ^= field_hasher(current.get().GetFieldName());
      }
      to_hash.pop();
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
