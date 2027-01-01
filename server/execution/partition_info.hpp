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

#include <vector>

#include "iresearch/formats/column/row_use.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

struct ColumnPartitionData {
  explicit ColumnPartitionData(Value partition_val)
    : min_val(partition_val), max_val(std::move(partition_val)) {}

  Value min_val;
  Value max_val;
};

struct SourcePartitionInfo {
  //! The current batch index
  //! This is only set in case RequiresBatchIndex() is true, and the source has
  //! support for it (SupportsBatchIndex()) Otherwise this is left on
  //! INVALID_INDEX The batch index is a globally unique, increasing index that
  //! should be used to maintain insertion order
  //! //! in conjunction with parallelism
  optional_idx batch_index;
  //! The minimum batch index that any thread is currently actively reading
  optional_idx min_batch_index;
  //! Column partition data
  std::vector<ColumnPartitionData> partition_data;
};

struct OperatorPartitionInfo {
  OperatorPartitionInfo() = default;
  explicit OperatorPartitionInfo(bool batch_index) : batch_index(batch_index) {}
  OperatorPartitionInfo(bool batch_index, optional_idx preferred_batch_size)
    : batch_index(batch_index), preferred_batch_size(preferred_batch_size) {}
  explicit OperatorPartitionInfo(std::vector<column_t> partition_columns_p)
    : partition_columns(std::move(partition_columns_p)) {}

  bool batch_index = false;
  bool any_batch_order = false;
  bool order_dependent = false;
  irs::RowUse row_use = irs::RowUse::InOrder;
  optional_idx preferred_batch_size;
  std::vector<column_t> partition_columns;

  static OperatorPartitionInfo NoPartitionInfo() {
    return OperatorPartitionInfo(false);
  }
  static OperatorPartitionInfo BatchIndex(
    optional_idx preferred_batch_size = optional_idx()) {
    return OperatorPartitionInfo(true, preferred_batch_size);
  }
  static OperatorPartitionInfo BatchesInAnyOrder() {
    OperatorPartitionInfo result(true);
    result.any_batch_order = true;
    return result;
  }
  static OperatorPartitionInfo InOrder() {
    OperatorPartitionInfo result(false);
    result.order_dependent = true;
    return result;
  }
  static OperatorPartitionInfo PartitionColumns(std::vector<column_t> columns) {
    return OperatorPartitionInfo(std::move(columns));
  }
  bool RequiresPartitionColumns() const { return !partition_columns.empty(); }
  bool RequiresBatchIndex() const { return batch_index; }
  bool RequiresOrder() const {
    return order_dependent || (batch_index && !any_batch_order);
  }
  bool AnyRequired() const {
    return RequiresPartitionColumns() || RequiresBatchIndex();
  }
};

struct OperatorPartitionData {
  explicit OperatorPartitionData(idx_t batch_index)
    : batch_index(batch_index) {}

  idx_t batch_index;
  std::vector<ColumnPartitionData> partition_data;
};

}  // namespace duckdb
