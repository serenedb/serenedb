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

#include <span>

#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/execution/join/comparison_join.hpp"
#include "server/execution/sort/sort.hpp"
#include "server/execution/sort/sorted_rows.hpp"

namespace duckdb {

//! PhysicalRangeJoin represents one or more inequality range join predicates
//! between two tables
class PhysicalRangeJoin : public PhysicalComparisonJoin {
 public:
  class GlobalSortedTable;

  class JoinKeys {
   public:
    JoinKeys(ClientContext& client, const PhysicalComparisonJoin& op,
             idx_t child);

    idx_t Compute(DataChunk& input, Vector& primary);

    //! Holds a vector of incoming sorting columns
    DataChunk keys;

   private:
    // Merge the NULLs of all non-DISTINCT predicates into the primary so they
    // sort to the end.
    idx_t MergeNulls(Vector& primary);

    const PhysicalComparisonJoin& op;
    ExpressionExecutor executor;
  };

  class LocalSortedTable {
   public:
    LocalSortedTable(ExecutionContext& context, GlobalSortedTable& global_table,
                     const idx_t child);

    void Sink(ExecutionContext& context, DataChunk& input);
    void ResetForReuse(ExecutionContext& context);

    //! The global table we are connected to
    GlobalSortedTable& global_table;
    //! The local sort state
    std::unique_ptr<LocalSinkState> local_sink;
    JoinKeys join_keys;
    //! The sort data
    DataChunk sort_chunk;
    //! The number of NULL values
    idx_t has_null{0};
    //! The total number of rows
    idx_t count{0};
  };

  class GlobalSortedTable {
   public:
    GlobalSortedTable(ClientContext& client,
                      std::span<const BoundOrderByNode> orders,
                      const std::vector<LogicalType>& payload_types,
                      const PhysicalComparisonJoin& op, idx_t expected_rows);

    idx_t Count() const { return count; }

    idx_t BlockCount() const {
      return irs::math::DivCeil64(count, STANDARD_VECTOR_SIZE);
    }

    idx_t BlockStart(idx_t i) const {
      return std::min<idx_t>(i * STANDARD_VECTOR_SIZE, count);
    }

    idx_t BlockEnd(idx_t i) const { return BlockStart(i + 1) - 1; }

    idx_t BlockSize(idx_t i) const {
      return i < BlockCount()
               ? std::min<idx_t>(STANDARD_VECTOR_SIZE, count - BlockStart(i))
               : 0;
    }

    void InitializeMatches(Allocator& allocator);

    //! Combine local states
    void Combine(ExecutionContext& context, LocalSortedTable& ltable);
    void ResetForReuse(ClientContext& client);
    void Finalize(ClientContext& client) {
      Finalize(client, sort->GetKeyRanges(*global_sink));
    }
    void Finalize(ClientContext& client,
                  std::span<const irs::KeyRange> ranges) {
      sorted = sort->GetSortedRows(client, *global_sink, ranges);
    }
    //! Schedules the materialisation process.
    void Materialize(Pipeline& pipeline, Event& event);
    //! The hosting operator
    const PhysicalComparisonJoin& op;
    const std::vector<LogicalType> payload_types;
    const idx_t expected_rows;
    //! The sort description
    std::unique_ptr<Sort> sort;
    //! The shared sort state
    std::unique_ptr<GlobalSinkState> global_sink;
    //! Whether or not the RHS has NULL values
    std::atomic<idx_t> has_null;
    //! The total number of rows in the RHS
    std::atomic<idx_t> count;
    std::unique_ptr<irs::SortedRows> sorted;
    //! A bool indicating for each tuple in the RHS if they found a match (only
    //! used in FULL OUTER JOIN)
    bool* found_match = nullptr;
    irs::TrackedVector<uint8_t> owned_matches;
  };

  class SortedTableReader {
   public:
    explicit SortedTableReader(const GlobalSortedTable& table);

    void Gather(idx_t begin, std::span<const idx_t> positions,
                DataChunk& result);
    void Scan(idx_t begin, idx_t count, DataChunk& result);

    irs::SortedRows::Reader rows;

   private:
    irs::RowGatherer gatherer;
    SelectionVector repeated;
  };

 public:
  PhysicalRangeJoin(PhysicalPlan& physical_plan, LogicalComparisonJoin& op,
                    PhysicalOperatorType type, PhysicalOperator& left,
                    PhysicalOperator& right, std::vector<JoinCondition> cond,
                    JoinType join_type, idx_t estimated_cardinality,
                    std::unique_ptr<JoinFilterPushdownInfo> pushdown_info);

  // Projection mappings
  using ProjectionMapping = std::vector<idx_t>;
  ProjectionMapping left_projection_map;
  ProjectionMapping right_projection_map;

  //! The full set of types (left + right child)
  std::vector<LogicalType> unprojected_types;

 public:
  // Compare conditions for priority
  static bool LessThan(const JoinCondition& a, const JoinCondition& b);

  // Apply a tail condition to the current selection
  static idx_t SelectJoinTail(const ExpressionType& condition,
                              const Vector& left, const Vector& right,
                              const SelectionVector* sel, idx_t count,
                              SelectionVector* true_sel);

  //! Utility to project full width internal chunks to projected results
  void ProjectResult(DataChunk& chunk, DataChunk& result) const;
};

}  // namespace duckdb
