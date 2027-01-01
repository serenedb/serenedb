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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "server/function/aggregate/list_segment.hpp"
#include "server/function/aggregate_function.hpp"

namespace duckdb {

template<typename STATE, typename LENGTH_OF, typename MAKE_WRITER>
void FinalizeLists(Vector& state_vector, Vector& result, idx_t count,
                   idx_t offset, LENGTH_OF length_of, MAKE_WRITER make_writer) {
  const auto states = state_vector.Values<STATE*>();
  auto written = ListVector::GetListSize(result);
  auto total = written;
  for (idx_t i = 0; i < count; i++) {
    total += length_of(*states[i].GetValue()).value_or(0);
  }
  ListVector::Reserve(result, total);

  auto lists = FlatVector::Writer<list_entry_t>(result, count, offset);
  auto write = make_writer();
  for (idx_t i = 0; i < count; i++) {
    auto& state = *states[i].GetValue();
    if (!length_of(state)) {
      lists.WriteNull();
      continue;
    }
    const auto begin = written;
    written = write(state, begin);
    lists.WriteValue({begin, written - begin});
  }
  D_ASSERT(written == total);
  ListVector::SetListSize(result, written);
  result.Verify();
}

//! The state of the "list" aggregate - shared by aggregates that buffer their
//! input in a linked list
struct ListAggState {
  using STATE_TYPE = StateListType<StateReturnType>;

  LinkedList linked_list;
};

struct ListFunction {
  static bool IgnoreNull() { return false; }

  static LogicalType GetElementType(AggregateInputData& aggr_input_data) {
    return ListType::GetChildType(aggr_input_data.function.GetReturnType());
  }
};

//! Appends the i-th input row to the i-th state's linked list.
//! When IGNORE_NULLS is set, NULL input rows are not appended.
template<bool IGNORE_NULLS = false>
inline void ListUpdateFunction(Vector inputs[],
                               AggregateInputData& aggr_input_data,
                               idx_t input_count, Vector& state_vector,
                               idx_t count) {
  D_ASSERT(input_count >= 1);  // see AggregateFunction::UnaryScatterUpdate
  auto& input = inputs[0];
  RecursiveUnifiedVectorFormat input_data;
  Vector::RecursiveToUnifiedFormat(input, input_data);

  auto states = state_vector.Values<ListAggState*>();

  ListSegmentFunctions functions;
  GetSegmentDataFunctions(functions, input.GetType());

  const auto is_appended = [&](idx_t i) {
    return !IGNORE_NULLS || input_data.unified.validity.RowIsValid(
                              input_data.unified.sel->get_index(i));
  };
  for (idx_t i = 0; i < count;) {
    if (!is_appended(i)) {
      i++;
      continue;
    }
    auto state = states[i].GetValue();
    idx_t run_end = i + 1;
    while (run_end < count && states[run_end].GetValue() == state &&
           is_appended(run_end)) {
      run_end++;
    }
    aggr_input_data.allocator.AlignNext();
    functions.AppendRows(aggr_input_data.allocator, state->linked_list,
                         input_data, i, run_end - i);
    i = run_end;
  }
}

//! Clustered variant of ListUpdateFunction - appends the rows of each run to
//! that run's state. Contiguous runs are appended in a single batch; scattered
//! runs are appended row by row.
template<bool IGNORE_NULLS = false>
inline void ListClusterUpdate(Vector inputs[],
                              AggregateInputData& aggr_input_data,
                              idx_t input_count, const ClusteredAggr& clustered,
                              idx_t count) {
  D_ASSERT(input_count >= 1);  // see AggregateFunction::UnaryScatterUpdate
  auto& input = inputs[0];
  RecursiveUnifiedVectorFormat input_data;
  Vector::RecursiveToUnifiedFormat(input, input_data);

  ListSegmentFunctions functions;
  GetSegmentDataFunctions(functions, input.GetType());

  for (auto& run : clustered.runs()) {
    auto& state = *reinterpret_cast<ListAggState*>(run.state);
    auto run_sel = run.sel;

    if (!IGNORE_NULLS && !run_sel) {
      // contiguous run covering [0, run.count) without NULL filtering - append
      // in a single batch
      aggr_input_data.allocator.AlignNext();
      functions.AppendRows(aggr_input_data.allocator, state.linked_list,
                           input_data, 0, run.count);
      continue;
    }

    // scattered run and/or NULL filtering - append the consecutive valid rows
    // together
    const auto entry_at = [&](idx_t k) -> idx_t {
      return run_sel ? run_sel[k] : k;
    };
    const auto is_appended = [&](idx_t entry_idx) {
      return !IGNORE_NULLS || input_data.unified.validity.RowIsValid(
                                input_data.unified.sel->get_index(entry_idx));
    };
    for (idx_t k = 0; k < run.count;) {
      const auto entry_idx = entry_at(k);
      if (!is_appended(entry_idx)) {
        k++;
        continue;
      }
      idx_t run_end = k + 1;
      while (run_end < run.count &&
             entry_at(run_end) == entry_idx + (run_end - k) &&
             is_appended(entry_at(run_end))) {
        run_end++;
      }
      aggr_input_data.allocator.AlignNext();
      functions.AppendRows(aggr_input_data.allocator, state.linked_list,
                           input_data, entry_idx, run_end - k);
      k = run_end;
    }
  }
}

inline void ListAbsorbState(ListAggState& source, ListAggState& target) {
  if (source.linked_list.total_capacity == 0) {
    // NULL, no need to append. This can happen with a filtered aggregate.
    return;
  }
  if (target.linked_list.total_capacity == 0) {
    target.linked_list = source.linked_list;
    return;
  }

  // Append the linked list.
  target.linked_list.last_segment->next = source.linked_list.first_segment;
  target.linked_list.last_segment = source.linked_list.last_segment;
  target.linked_list.total_capacity += source.linked_list.total_capacity;
}

inline void ListAbsorbFunction(Vector& states_vector, Vector& combined,
                               AggregateInputData& aggr_input_data,
                               idx_t count) {
  D_ASSERT(aggr_input_data.combine_type ==
           AggregateCombineType::ALLOW_DESTRUCTIVE);

  auto states = states_vector.Values<ListAggState*>();
  auto combined_ptr = FlatVector::GetDataMutable<ListAggState*>(combined);
  for (idx_t i = 0; i < count; i++) {
    ListAbsorbState(*states[i].GetValue(), *combined_ptr[i]);
  }
}

//! OP provides GetElementType(aggr_input_data), returning the type of the
//! values stored in the linked list
template<typename OP>
void ListCombineFunction(Vector& states_vector, Vector& combined,
                         AggregateInputData& aggr_input_data, idx_t count) {
  // Can we use destructive combining?
  if (aggr_input_data.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE &&
      !aggr_input_data.combine_multiplicities) {
    ListAbsorbFunction(states_vector, combined, aggr_input_data, count);
    return;
  }

  auto states = states_vector.Values<ListAggState*>();
  auto combined_ptr = FlatVector::GetDataMutable<ListAggState*>(combined);

  auto element_type = OP::GetElementType(aggr_input_data);
  ListSegmentFunctions functions;
  GetSegmentDataFunctions(functions, element_type);
  UnifiedVectorFormat multiplicities;
  const int64_t* multiplicity_data = nullptr;
  if (aggr_input_data.combine_multiplicities) {
    aggr_input_data.combine_multiplicities->ToUnifiedFormat(multiplicities);
    multiplicity_data = UnifiedVectorFormat::GetData<int64_t>(multiplicities);
  }

  for (idx_t i = 0; i < count; i++) {
    auto& source = *states[i].GetValue();
    auto& target = *combined_ptr[i];
    idx_t multiplicity = 1;
    if (multiplicity_data) {
      const auto multiplicity_idx = multiplicities.sel->get_index(i);
      if (!multiplicities.validity.RowIsValid(multiplicity_idx)) {
        continue;
      }
      const auto signed_multiplicity = multiplicity_data[multiplicity_idx];
      if (signed_multiplicity < 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("combine_aggr multiplicity must be non-negative"));
      }
      multiplicity = static_cast<idx_t>(signed_multiplicity);
    }
    if (multiplicity == 0 || source.linked_list.total_capacity == 0) {
      continue;
    }
    if (multiplicity == 1 && aggr_input_data.combine_type ==
                               AggregateCombineType::ALLOW_DESTRUCTIVE) {
      ListAbsorbState(source, target);
      continue;
    }

    const auto entry_count = source.linked_list.total_capacity;
    Vector input(element_type, entry_count);
    functions.BuildListVector(source.linked_list, input, 0);

    RecursiveUnifiedVectorFormat input_data;
    Vector::RecursiveToUnifiedFormat(input, input_data);

    for (idx_t repeat_idx = 0; repeat_idx < multiplicity; repeat_idx++) {
      functions.AppendListEntry(aggr_input_data.allocator, target.linked_list,
                                input_data, list_entry_t(0, entry_count));
    }
  }
}

}  // namespace duckdb
