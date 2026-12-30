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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/optimizer/column_index_map.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {

struct IcebergTableFilters {
  using filter_set_t = column_index_map<std::unique_ptr<ExpressionFilter>>;
  using iterator = filter_set_t::iterator;
  using const_iterator = filter_set_t::const_iterator;

 public:
  bool HasFilters() const { return !table_filters.empty(); }
  idx_t FilterCount() const { return table_filters.size(); }
  void PushFilter(const ColumnIndex& column_idx,
                  std::unique_ptr<ExpressionFilter> table_filter) {
    D_ASSERT(table_filters.find(column_idx) == table_filters.end());
    table_filters[column_idx] = std::move(table_filter);
  }
  optional_ptr<const ExpressionFilter> TryGetFilterByColumnIndex(
    const ColumnIndex& column_idx) const {
    auto entry = table_filters.find(column_idx);
    if (entry == table_filters.end()) {
      return nullptr;
    }
    return entry->second.get();
  }
  struct PartitionFilter {
    const IcebergColumnDefinition* column = nullptr;
    const ExpressionFilter* filter = nullptr;
    std::unique_ptr<ExpressionFilter> extracted;
  };
  void BindPartitionFilters(const IcebergTableMetadata& metadata,
                            const IcebergTableSchema& schema);
  const PartitionFilter* GetPartitionFilter(uint64_t source_id) const {
    const auto it = partition_filters.find(source_id);
    return it != partition_filters.end() && it->second.filter ? &it->second
                                                              : nullptr;
  }

  iterator begin() {  // NOLINT: match stl API
    return table_filters.begin();
  }
  iterator end() {  // NOLINT: match stl API
    return table_filters.end();
  }
  const_iterator begin() const {  // NOLINT: match stl API
    return table_filters.begin();
  }
  const_iterator end() const {  // NOLINT: match stl API
    return table_filters.end();
  }

 private:
  filter_set_t table_filters;
  irs::containers::FlatHashMap<uint64_t, PartitionFilter> partition_filters;
};

}  // namespace duckdb
