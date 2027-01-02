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

#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/progress_data.hpp"

namespace duckdb {

struct AggregateInput {
  idx_t rows;
  bool knows_rows = false;

  double LikelyRows() const {
    static constexpr double ROWS_PER_GUESSED = 2;
    return static_cast<double>(rows) * (knows_rows ? 1 : ROWS_PER_GUESSED);
  }
};

class GroupTable {
 public:
  GroupTable(const GroupedAggregateData& op,
             TupleDataValidityType group_validity);

  std::unique_ptr<GroupedAggregateHashTable> CreateHT(
    ClientContext& context, const idx_t capacity, const idx_t radix_bits) const;
  bool StoresHashOnly() const;
  const std::shared_ptr<TupleDataLayout>& GetLayoutPtr() const {
    return StoresHashOnly() ? hash_layout_ptr : layout_ptr;
  }
  const TupleDataLayout& GetLayout() const { return *GetLayoutPtr(); }
  std::vector<column_t> ReadGroupColumns() const;
  bool ReadsValues() const { return !op.counts_groups && op.ReadsGroup(0); }
  bool ReadsTextsOfAllGroups() const;
  std::vector<LogicalType> ScanChunkTypes() const;
  void PopulateOutput(DataChunk& scan_chunk, DataChunk& chunk) const;

 public:
  const GroupedAggregateData& op;
  //! Whether there are no NULLs in the groups
  const TupleDataValidityType group_validity;

 protected:
  void PopulateGroupChunk(DataChunk& group_chunk, DataChunk& input_chunk) const;

 private:
  std::shared_ptr<TupleDataLayout> layout_ptr;
  std::shared_ptr<TupleDataLayout> hash_layout_ptr;
};

}  // namespace duckdb
