////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <optional>
#include <span>

#include "iresearch/common/common.hpp"
#include "iresearch/common/row_operations/row_operations.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/execution/operator/aggregate/aggregate_object.hpp"

namespace duckdb {

class BufferManager;

class BaseAggregateHashTable {
 public:
  BaseAggregateHashTable(ClientContext& context, Allocator& allocator,
                         std::span<const AggregateObject> aggregates,
                         std::vector<LogicalType> payload_types);
  virtual ~BaseAggregateHashTable() = default;

 protected:
  static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = 20000;

  static bool AllAggregatesClustered(
    std::span<const AggregateObject> aggregates);
  static idx_t CountAggregatesClustered(
    std::span<const AggregateObject> aggregates);
  void UpdateOneGroup(RowOperationsState& row_state, uintptr_t address,
                      idx_t count, DataChunk& payload,
                      const std::vector<idx_t>* filter, bool all_clustered);

  Allocator& allocator;
  BufferManager& buffer_manager;
  //! A helper for managing offsets into the data buffers
  std::shared_ptr<TupleDataLayout> layout_ptr;
  //! The types of the payload columns stored in the hashtable
  std::vector<LogicalType> payload_types;
  //! Intermediate structures and data for aggregate filters
  AggregateFilterDataSet filter_set;
  std::optional<Vector> group_address;
};

}  // namespace duckdb
