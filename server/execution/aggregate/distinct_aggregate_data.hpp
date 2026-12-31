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

#include "iresearch/utils/optional_idx.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"

namespace duckdb {

class GroupedAggregateData;

struct DistinctAggregateCollectionInfo {
 public:
  DistinctAggregateCollectionInfo(
    const std::vector<std::unique_ptr<Expression>>& aggregates,
    std::vector<idx_t> indices);

 public:
  // The indices of the aggregates that are distinct
  std::vector<idx_t> indices;
  // The amount of radix_tables that are occupied
  idx_t table_count;
  //! The first aggregate of every table, which fills it. Not equal to indices
  //! if aggregates share input data
  std::vector<idx_t> table_indices;
  //! The table of every distinct aggregate, at the index of the aggregate. This
  //! indirection is used to allow two aggregates to share the same input data
  std::vector<optional_idx> table_map;
  const std::vector<std::unique_ptr<Expression>>& aggregates;
  // Total amount of children of the distinct aggregates
  idx_t total_child_count;

 public:
  static std::unique_ptr<DistinctAggregateCollectionInfo> Create(
    std::vector<std::unique_ptr<Expression>>& aggregates);
  const std::vector<idx_t>& Indices() const { return this->indices; }

 private:
  //! Returns the amount of tables that are occupied
  idx_t CreateTableIndexMap();
};

struct DistinctAggregateData {
 public:
  //! Persistent + shared (read-only) data for the distinct aggregates
  DistinctAggregateData(const DistinctAggregateCollectionInfo& info,
                        TupleDataValidityType distinct_validity)
    : DistinctAggregateData(info, {}, nullptr, distinct_validity) {}
  DistinctAggregateData(
    const DistinctAggregateCollectionInfo& info, const GroupingSet& groups,
    const std::vector<std::unique_ptr<Expression>>* group_expressions,
    TupleDataValidityType distinct_validity);
  //! The data used by the hashtables
  std::vector<std::unique_ptr<GroupedAggregateData>> grouped_aggregate_data;
  //! The hashtables
  std::vector<std::unique_ptr<RadixPartitionedHashTable>> radix_tables;
  //! The groups (arguments)
  std::vector<GroupingSet> grouping_sets;
  const DistinctAggregateCollectionInfo& info;

 public:
  bool IsDistinct(idx_t index) const;
  idx_t TableCount() const;
};

struct DistinctAggregateState {
 public:
  DistinctAggregateState(const DistinctAggregateData& data,
                         ClientContext& client, const AggregateInput& input);

  //! The executor
  ExpressionExecutor child_executor;
  //! The global sink states of the hash tables
  std::vector<std::unique_ptr<GlobalSinkState>> radix_states;
  //! Output chunks to receive distinct data from hashtables
  std::vector<std::unique_ptr<DataChunk>> distinct_output_chunks;
};

}  // namespace duckdb
