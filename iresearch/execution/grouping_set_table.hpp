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

#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp"
#include "iresearch/execution/physical_operator_states.hpp"
#include "iresearch/execution/progress_data.hpp"
#include "iresearch/parser/group_by_node.hpp"

namespace duckdb {

struct AggregateInput {
  idx_t rows;
  idx_t tables;
  bool knows_rows = false;

  double LikelyRows() const {
    static constexpr double ROWS_PER_GUESSED = 2;
    return static_cast<double>(rows) * (knows_rows ? 1 : ROWS_PER_GUESSED);
  }
};

class GroupingSetTable {
 public:
  GroupingSetTable(GroupingSet& grouping_set, const GroupedAggregateData& op,
                   TupleDataValidityType group_validity);

  std::unique_ptr<GroupedAggregateHashTable> CreateHT(
    ClientContext& context, const idx_t capacity, const idx_t radix_bits) const;
  void InitializeLayout();
  std::shared_ptr<TupleDataLayout> GetLayoutPtr() const;
  const TupleDataLayout& GetLayout() const;
  std::vector<column_t> ReadGroupColumns() const;
  bool CountsGroups() const;
  bool StoresHashOnly() const;
  std::vector<LogicalType> ScanChunkTypes() const;
  void PopulateOutput(DataChunk& scan_chunk, DataChunk& chunk) const;

 public:
  GroupingSet& grouping_set;
  //! The indices specified in the groups_count that do not appear in the
  //! grouping_set
  std::vector<idx_t> null_groups;
  const GroupedAggregateData& op;
  std::vector<LogicalType> group_types;
  //! The GROUPING values that belong to this hash table
  std::vector<Value> grouping_values;
  //! Whether there are no NULLs in the groups
  const TupleDataValidityType group_validity;

 protected:
  void PopulateGroupChunk(DataChunk& group_chunk, DataChunk& input_chunk) const;

 private:
  void SetGroupingValues();
  std::vector<LogicalType> StoredGroupTypes() const;

  std::shared_ptr<TupleDataLayout> layout_ptr;
};

}  // namespace duckdb
