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

#include <memory>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/parallel/task.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"
#include "server/execution/context.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/operator_states.hpp"

namespace duckdb {

//! Shared information about a collection of distinct aggregates
struct DistinctAggregateCollectionInfo {
  //! Distinct aggregates with equal inputs share a radix table. It is filled
  //! and scanned once, and its distinct rows go to every aggregate that shares
  //! it.
  struct Table {
    std::vector<idx_t> aggregates;
    std::unique_ptr<Expression> filter;
  };

  static std::unique_ptr<DistinctAggregateCollectionInfo> Create(
    const std::vector<std::unique_ptr<Expression>>& aggregates);

  const std::vector<std::unique_ptr<Expression>>& aggregates;
  std::vector<Table> tables;
};

struct DistinctAggregateData {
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
};

struct DistinctAggregateLocalState {
  DistinctAggregateLocalState(const DistinctAggregateData& data,
                              ExecutionContext& context);

  //! The local sink states of the hash tables
  std::vector<std::unique_ptr<LocalSinkState>> radix_states;
  std::vector<std::unique_ptr<ExpressionExecutor>> filters;
  SelectionVector selected;
};

struct DistinctAggregateState {
  DistinctAggregateState(const DistinctAggregateData& data,
                         ClientContext& client, const AggregateInput& input);

  void Sink(ExecutionContext& context, DataChunk& chunk,
            DistinctAggregateLocalState& lstate,
            InterruptState& interrupt_state);
  void Combine(ExecutionContext& context, DistinctAggregateLocalState& lstate);
  void Finalize(ClientContext& context);
  void ResetLocalState(ExecutionContext& context,
                       DistinctAggregateLocalState& lstate);

  const DistinctAggregateData& data;
  //! The global sink states of the hash tables
  std::vector<std::unique_ptr<GlobalSinkState>> radix_states;
};

class DistinctAggregateScan {
 public:
  struct Position {
    idx_t table_idx = 0;
    std::unique_ptr<LocalSourceState> source;
  };

  DistinctAggregateScan(ClientContext& context, DistinctAggregateState& state);

  idx_t MaxThreads() const { return _max_threads; }

  template<typename OnRows>
  TaskExecutionResult Read(ExecutionContext& context,
                           InterruptState& interrupt_state, Position& position,
                           OnRows on_rows) const {
    const auto& data = _state.data;
    auto& table_idx = position.table_idx;
    for (; table_idx < _sources.size(); table_idx++) {
      const auto& radix_table = *data.radix_tables[table_idx];
      if (!position.source) {
        // Because we can block, we need to make sure we preserve this state
        position.source = radix_table.GetLocalSourceState(context);
      }
      OperatorSourceInput source_input{*_sources[table_idx], *position.source,
                                       interrupt_state};

      DataChunk rows;
      rows.Initialize(context.client,
                      data.grouped_aggregate_data[table_idx]->group_types);
      while (true) {
        rows.Reset();
        const auto result = radix_table.GetData(
          context, rows, *_state.radix_states[table_idx], source_input);
        if (result == SourceResultType::FINISHED) {
          D_ASSERT(rows.size() == 0);
          break;
        }
        if (result == SourceResultType::BLOCKED) {
          return TaskExecutionResult::TASK_BLOCKED;
        }
        on_rows(data.info.tables[table_idx], rows);
      }
      position.source.reset();
    }
    return TaskExecutionResult::TASK_FINISHED;
  }

 private:
  DistinctAggregateState& _state;
  //! The GlobalSourceStates for all the radix tables of the distinct aggregates
  std::vector<std::unique_ptr<GlobalSourceState>> _sources;
  idx_t _max_threads = 0;
};

}  // namespace duckdb
