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

#include <absl/container/fixed_array.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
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
  const auto row_count = input.size();
  for (idx_t i = 0; i < bound_pivot.group_count; i++) {
    chunk.data[i].Reference(input.data[i]);
  }
  const auto position_lists =
    FlatVector::GetData<list_entry_t>(input.data.back());
  const auto& position_lists_validity = FlatVector::Validity(input.data.back());
  const auto& position_values = ListVector::GetChild(input.data.back());
  const auto* positions = FlatVector::GetData<int32_t>(position_values);
  const auto& position_validity = FlatVector::Validity(position_values);

  // initialize all aggregate columns with the empty aggregate value
  // if there are multiple aggregates the columns are in order of
  // [AGGR1][AGGR2][AGGR1][AGGR2] so we need to alternate the empty_aggregate
  // that we use
  idx_t aggregate = 0;
  for (idx_t c = bound_pivot.group_count; c < chunk.ColumnCount(); c++) {
    chunk.data[c].Reference(empty_aggregates[aggregate], count_t(row_count));
    chunk.data[c].Flatten();
    aggregate++;
    if (aggregate >= empty_aggregates.size()) {
      aggregate = 0;
    }
  }

  // move the pivots to the given columns
  const auto aggregate_count = empty_aggregates.size();
  const auto value_columns = chunk.ColumnCount() - bound_pivot.group_count;
  const auto pivot_count = value_columns / aggregate_count;
  absl::FixedArray<const list_entry_t*> value_lists(aggregate_count);
  for (idx_t aggr = 0; aggr < aggregate_count; ++aggr) {
    const auto* lists = FlatVector::GetData<list_entry_t>(
      input.data[bound_pivot.group_count + aggr]);
    value_lists[aggr] = lists;
    for (idx_t r = 0; r < row_count; ++r) {
      if (position_lists_validity.RowIsValid(r) &&
          position_lists[r].length != lists[r].length) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Pivot - unaligned lists between values and columns!?"));
      }
    }
  }

  const auto visit = [&](auto&& match) {
    for (idx_t r = 0; r < row_count; ++r) {
      if (!position_lists_validity.RowIsValid(r)) {
        continue;
      }
      const auto list = position_lists[r];
      for (idx_t l = 0; l < list.length; ++l) {
        const auto element = list.offset + l;
        if (position_validity.RowIsValid(element)) {
          match(r, static_cast<idx_t>(positions[element]), l);
        }
      }
    }
  };
  std::vector<idx_t> offsets(pivot_count + 1, 0);
  visit([&](idx_t, idx_t pivot, idx_t) { ++offsets[pivot + 1]; });
  for (idx_t p = 0; p < pivot_count; ++p) {
    offsets[p + 1] += offsets[p];
  }
  const auto count = offsets.back();
  if (!count) {
    return OperatorResultType::NEED_MORE_INPUT;
  }

  irs::ScratchVector<sel_t> indices((aggregate_count + 1) * count);
  auto* rows = indices.data();
  auto* sources = rows + count;
  visit([&](idx_t r, idx_t pivot, idx_t l) {
    const auto dst = offsets[pivot]++;
    rows[dst] = UnsafeNumericCast<sel_t>(r);
    for (idx_t aggr = 0; aggr < aggregate_count; ++aggr) {
      sources[aggr * count + dst] =
        UnsafeNumericCast<sel_t>(value_lists[aggr][r].offset + l);
    }
  });

  for (idx_t aggr = 0; aggr < aggregate_count; ++aggr) {
    const auto& source =
      ListVector::GetChild(input.data[bound_pivot.group_count + aggr]);
    const SelectionVector selection(sources + aggr * count, count);
    idx_t begin = 0;
    for (idx_t p = 0; p < pivot_count; ++p) {
      auto& target =
        chunk.data[bound_pivot.group_count + p * aggregate_count + aggr];
      while (begin < offsets[p]) {
        auto end = begin + 1;
        while (end < offsets[p] && rows[end] == rows[end - 1] + 1) {
          ++end;
        }
        D_ASSERT(end == offsets[p] || rows[end - 1] < rows[end]);
        VectorOperations::Copy(source, target, selection, end, begin,
                               rows[begin]);
        begin = end;
      }
    }
  }
  return OperatorResultType::NEED_MORE_INPUT;
}

}  // namespace duckdb
