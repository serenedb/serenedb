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

#include "server/execution/projection/pivot.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/planner/expression/aggregate.hpp"

namespace duckdb {

PhysicalPivot::PhysicalPivot(PhysicalPlan& physical_plan,
                             std::vector<LogicalType> types_p,
                             PhysicalOperator& child,
                             BoundPivotInfo bound_pivot_p)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::PIVOT,
                     std::move(types_p), child.estimated_cardinality),
    bound_pivot(std::move(bound_pivot_p)) {
  children.push_back(child);
  // extract the empty aggregate expressions
  for (auto& aggr_expr : bound_pivot.aggregates) {
    auto& aggr = downCast<BoundAggregateExpression>(*aggr_expr);
    // for each aggregate, initialize an empty aggregate state and finalize it
    // immediately
    const auto state_size = aggr.Function().GetStateSize(aggr.BindInfo().get());
    auto state = std::make_unique_for_overwrite<data_t[]>(state_size);
    Vector state_vector(LogicalType::POINTER, 1);
    SetStateAddresses(state_vector, state.get(), state_size, 1);
    const AggregateStates states(aggr.Function(), aggr.BindInfo().get(),
                                 state_vector, 1, physical_plan.ArenaRef());
    Vector result_vector(aggr_expr->GetReturnType(), 1);
    AggregateFinalizeInputData aggr_input_data(aggr, physical_plan.ArenaRef());
    aggr.Function().GetStateFinalizeCallback()(state_vector, aggr_input_data,
                                               result_vector, 1, 0);
    empty_aggregates.push_back(result_vector.GetValue(0));
  }
}

OperatorResultType PhysicalPivot::Execute(ExecutionContext& context,
                                          DataChunk& input, DataChunk& chunk,
                                          GlobalOperatorState& gstate,
                                          OperatorState& state) const {
  // copy the groups as-is
  input.Flatten();
  for (idx_t i = 0; i < bound_pivot.group_count; i++) {
    chunk.data[i].Reference(input.data[i]);
  }
  const auto position_lists =
    FlatVector::GetData<list_entry_t>(input.data.back());
  const auto& position_lists_validity = FlatVector::Validity(input.data.back());
  UnifiedVectorFormat position_format;
  ListVector::GetChild(input.data.back()).ToUnifiedFormat(position_format);
  const auto positions = UnifiedVectorFormat::GetData<int32_t>(position_format);

  // initialize all aggregate columns with the empty aggregate value
  // if there are multiple aggregates the columns are in order of
  // [AGGR1][AGGR2][AGGR1][AGGR2] so we need to alternate the empty_aggregate
  // that we use
  idx_t aggregate = 0;
  for (idx_t c = bound_pivot.group_count; c < chunk.ColumnCount(); c++) {
    chunk.data[c].Reference(empty_aggregates[aggregate], count_t(input.size()));
    chunk.data[c].Flatten();
    aggregate++;
    if (aggregate >= empty_aggregates.size()) {
      aggregate = 0;
    }
  }

  // move the pivots to the given columns
  const auto aggregate_count = empty_aggregates.size();
  const auto value_columns = chunk.ColumnCount() - bound_pivot.group_count;
  struct PivotMatch {
    idx_t row;
    idx_t element;
    idx_t column;
  };
  irs::TrackedVector<PivotMatch> matches;
  std::vector<idx_t> column_start(value_columns + 1, 0);
  for (idx_t r = 0; r < input.size(); r++) {
    if (!position_lists_validity.RowIsValid(r)) {
      continue;
    }
    const auto list = position_lists[r];
    for (idx_t aggr = 0; aggr < aggregate_count; aggr++) {
      auto pivot_value_lists = FlatVector::GetData<list_entry_t>(
        input.data[bound_pivot.group_count + aggr]);
      if (list.length != pivot_value_lists[r].length) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Pivot - unaligned lists between values and columns!?"));
      }
    }
    for (idx_t l = 0; l < list.length; l++) {
      const auto element = position_format.sel->get_index(list.offset + l);
      if (!position_format.validity.RowIsValid(element)) {
        // no position - that means this element is explicitly excluded from the
        // pivot list
        continue;
      }
      const auto column =
        static_cast<idx_t>(positions[element]) * aggregate_count;
      matches.push_back({r, l, column});
      for (idx_t aggr = 0; aggr < aggregate_count; aggr++) {
        column_start[column + aggr + 1]++;
      }
    }
  }
  for (idx_t c = 0; c < value_columns; c++) {
    column_start[c + 1] += column_start[c];
  }
  std::vector<idx_t> next(column_start.begin(), column_start.end() - 1);
  irs::ScratchVector<idx_t> target_rows(column_start.back());
  SelectionVector sources(std::max<idx_t>(column_start.back(), 1));
  for (auto& match : matches) {
    for (idx_t aggr = 0; aggr < aggregate_count; aggr++) {
      auto pivot_value_lists = FlatVector::GetData<list_entry_t>(
        input.data[bound_pivot.group_count + aggr]);
      auto position = next[match.column + aggr]++;
      D_ASSERT(position == column_start[match.column + aggr] ||
               target_rows[position - 1] < match.row);
      target_rows[position] = match.row;
      sources.set_index(position,
                        pivot_value_lists[match.row].offset + match.element);
    }
  }
  for (idx_t c = 0; c < value_columns; c++) {
    auto& source = ListVector::GetChild(
      input.data[bound_pivot.group_count + c % aggregate_count]);
    auto& target = chunk.data[bound_pivot.group_count + c];
    for (idx_t begin = column_start[c]; begin < column_start[c + 1];) {
      auto end = begin + 1;
      while (end < column_start[c + 1] &&
             target_rows[end] == target_rows[end - 1] + 1) {
        end++;
      }
      VectorOperations::Copy(source, target, sources, end, begin,
                             target_rows[begin]);
      begin = end;
    }
  }
  return OperatorResultType::NEED_MORE_INPUT;
}

}  // namespace duckdb
