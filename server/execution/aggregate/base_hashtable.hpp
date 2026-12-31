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

#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/object.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"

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
  static bool OnlyCountsRows(std::span<const AggregateObject> aggregates);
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
