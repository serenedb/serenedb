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

#include "iresearch/utils/optional_idx.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/progress_data.hpp"
#include "server/execution/sort/keyed_rows.hpp"
#include "server/execution/sort/row_format.hpp"
#include "server/execution/sort/sorted_rows.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

class ColumnDataCollection;

struct SortTop {
  idx_t offset;
  idx_t limit;
  std::shared_ptr<DynamicFilterData> filter;
  bool keeps_few_rows = false;
};

//! Class that sorts the data, follows the PhysicalOperator interface
class Sort {
 public:
  Sort(ClientContext& context, std::span<const BoundOrderByNode> orders,
       std::span<const LogicalType> input_types,
       std::span<const idx_t> projection_map)
    : Sort(context, orders, input_types, projection_map, std::nullopt) {}
  Sort(ClientContext& context, std::span<const BoundOrderByNode> orders,
       std::span<const LogicalType> input_types,
       std::span<const idx_t> projection_map, std::optional<SortTop> top);

  Sort(const Sort&) = delete;
  Sort& operator=(const Sort&) = delete;

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context, idx_t expected_rows) const;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const;
  SinkFinalizeType Finalize(ClientContext& context,
                            OperatorSinkFinalizeInput& input) const;

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext&, GlobalSinkState& sink) const {
    return GetBatchedSourceState(sink, optional_idx());
  }
  std::unique_ptr<GlobalSourceState> GetBatchedSourceState(
    GlobalSinkState& sink, optional_idx batch_size) const;
  void ReadAhead(ClientContext& context, GlobalSourceState& gstate,
                 LocalSourceState& lstate) const;
  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           OperatorSourceInput& input) const;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const;
  ProgressData GetSinkProgress(const GlobalSinkState& gstate,
                               const ProgressData& source_progress) const;

 public:
  //===--------------------------------------------------------------------===//
  // Non-Standard Interface
  //===--------------------------------------------------------------------===//
  void MaterializeColumnData(ExecutionContext& context,
                             OperatorSourceInput& input) const;
  std::unique_ptr<ColumnDataCollection> GetColumnData(
    OperatorSourceInput& input) const;

  std::vector<irs::KeyRange> GetKeyRanges(GlobalSinkState& sink) const;
  std::unique_ptr<irs::SortedRows> GetSortedRows(
    ClientContext& context, GlobalSinkState& sink,
    std::span<const irs::KeyRange> ranges) const;
  const irs::RowFormat& Format() const { return format; }
  const std::vector<column_t>& OutputColumns() const { return rows.Output(); }
  const std::optional<SortTop>& Top() const { return top; }

 private:
  idx_t MostRowsInOrder() const;

  std::vector<std::unique_ptr<Expression>> order_expressions;
  const irs::KeyedRows rows;
  const irs::RowFormat format;
  const std::optional<SortTop> top;
};

}  // namespace duckdb
