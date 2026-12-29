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

#include "server/execution/projection/tableinout_function.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"

namespace duckdb {

class TableInOutLocalState : public OperatorState {
 public:
  TableInOutLocalState() : row_index(0), new_row(true) {}

  std::unique_ptr<LocalTableFunctionState> local_state;
  idx_t row_index;
  bool new_row;
  DataChunk input_chunk;
  idx_t current_ordinality_idx = 1;
};

class TableInOutGlobalState : public GlobalOperatorState {
 public:
  TableInOutGlobalState() {}

  idx_t MaxThreads(idx_t source_max_threads) override {
    // If no state assume maximum parallelism as the source.
    if (!global_state) {
      return source_max_threads;
    }
    return global_state->MaxThreads();
  }

  std::unique_ptr<GlobalTableFunctionState> global_state;
};

PhysicalTableInOutFunction::PhysicalTableInOutFunction(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  BoundTableFunction function_p, std::unique_ptr<FunctionData> bind_data_p,
  std::vector<ColumnIndex> column_ids_p, std::vector<idx_t> projection_ids_p,
  std::unique_ptr<TableFilterSet> table_filters_p, idx_t estimated_cardinality,
  std::vector<column_t> project_input_p)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::INOUT_FUNCTION,
                     std::move(types), estimated_cardinality),
    function(std::move(function_p)),
    bind_data(std::move(bind_data_p)),
    column_ids(std::move(column_ids_p)),
    projection_ids(std::move(projection_ids_p)),
    table_filters(std::move(table_filters_p)),
    projected_input(std::move(project_input_p)) {}

std::unique_ptr<OperatorState> PhysicalTableInOutFunction::GetOperatorState(
  ExecutionContext& context) const {
  auto& gstate = downCast<TableInOutGlobalState>(*op_state);
  auto result = std::make_unique<TableInOutLocalState>();
  if (function.init_local) {
    TableFunctionInitInput input(bind_data.get(), column_ids, projection_ids,
                                 table_filters.get());
    input.scope = scope.get();
    result->local_state =
      function.init_local(context, input, gstate.global_state.get());
  }
  if (!projected_input.empty()) {
    std::vector<LogicalType> input_types;
    auto& child_types = children[0].get().GetTypes();
    idx_t input_length = child_types.size() - projected_input.size();
    for (idx_t k = 0; k < input_length; k++) {
      input_types.push_back(child_types[k]);
    }
    for (idx_t k = 0; k < projected_input.size(); k++) {
      D_ASSERT(projected_input[k] >= input_length);
    }
    result->input_chunk.Initialize(context.client, input_types);
  }
  return std::move(result);
}

std::unique_ptr<GlobalOperatorState>
PhysicalTableInOutFunction::GetGlobalOperatorState(
  ClientContext& context) const {
  auto result = std::make_unique<TableInOutGlobalState>();
  if (function.init_global) {
    TableFunctionInitInput input(bind_data.get(), column_ids, projection_ids,
                                 table_filters.get());
    input.scope = scope.get();
    result->global_state = function.init_global(context, input);
  }
  return std::move(result);
}

void PhysicalTableInOutFunction::SetOrdinality(
  DataChunk& chunk, const optional_idx& ordinality_column_idx,
  const idx_t& ordinality_idx, const idx_t& ordinality) {
  D_ASSERT(ordinality_column_idx.IsValid());
  if (ordinality > 0) {
    constexpr idx_t step = 1;
    chunk.data[ordinality_column_idx.GetIndex()].Sequence(
      static_cast<int64_t>(ordinality_idx), step, ordinality);
  }
}

OperatorResultType PhysicalTableInOutFunction::Execute(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate_p, OperatorState& state_p) const {
  auto& gstate = downCast<TableInOutGlobalState>(gstate_p);
  auto& state = downCast<TableInOutLocalState>(state_p);
  TableFunctionInput data(bind_data.get(), state.local_state.get(),
                          gstate.global_state.get());
  if (projected_input.empty()) {
    // straightforward case - no need to project input
    auto result = function.in_out_function(context, data, input, chunk);
    if (this->ordinality_idx.IsValid()) {
      const idx_t ordinality = chunk.size();
      SetOrdinality(chunk, this->ordinality_idx, state.current_ordinality_idx,
                    ordinality);
      state.current_ordinality_idx += ordinality;
    }
    chunk.SetChildCardinality(chunk.size());
    return result;
  }
  // when project_input is set we execute the input function row-by-row
  if (state.new_row) {
    if (state.row_index >= input.size()) {
      // finished processing this chunk
      state.new_row = true;
      state.row_index = 0;
      return OperatorResultType::NEED_MORE_INPUT;
    }
    // we are processing a new row: fetch the data for the current row
    state.input_chunk.Reset();
    // set up the input data to the table in-out function
    for (idx_t col_idx = 0; col_idx < state.input_chunk.ColumnCount();
         col_idx++) {
      ConstantVector::Reference(state.input_chunk.data[col_idx], count_t(1),
                                input.data[col_idx], state.row_index,
                                input.size());
    }
    state.row_index++;
    state.new_row = false;
    state.current_ordinality_idx = 1;
  }
  D_ASSERT(chunk.ColumnCount() > projected_input.size());
  D_ASSERT(state.row_index > 0);
  auto result =
    function.in_out_function(context, data, state.input_chunk, chunk);
  if (this->ordinality_idx.IsValid()) {
    const idx_t ordinality = chunk.size();
    SetOrdinality(chunk, this->ordinality_idx, state.current_ordinality_idx,
                  ordinality);
    state.current_ordinality_idx += ordinality;
  }
  if (chunk.size() > 0) {
    idx_t base_idx = chunk.ColumnCount() - projected_input.size();
    for (idx_t project_idx = 0; project_idx < projected_input.size();
         project_idx++) {
      ConstantVector::Reference(chunk.data[base_idx + project_idx],
                                count_t(chunk.size()),
                                input.data[projected_input[project_idx]],
                                state.row_index - 1, input.size());
    }
  }
  chunk.SetChildCardinality(chunk.size());
  if (result == OperatorResultType::FINISHED) {
    return result;
  }
  if (result == OperatorResultType::NEED_MORE_INPUT) {
    // we finished processing this row: move to the next row
    state.new_row = true;
  }
  return OperatorResultType::HAVE_MORE_OUTPUT;
}

InsertionOrderPreservingMap<std::string>
PhysicalTableInOutFunction::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  if (function.to_string) {
    TableFunctionToStringInput input(function, bind_data.get());
    auto to_string_result = function.to_string(input);
    for (auto& it : to_string_result) {
      result[it.first] = std::move(it.second);
    }
  } else {
    result["Name"] = function.GetName().GetIdentifierName();
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

InsertionOrderPreservingMap<ExplainValue>
PhysicalTableInOutFunction::ParamsToValue() const {
  if (!function.to_string_value) {
    return PhysicalOperator::ParamsToValue();
  }
  TableFunctionToStringInput input(function, bind_data.get());
  auto result = function.to_string_value(input);
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

OperatorFinalizeResultType PhysicalTableInOutFunction::FinalExecute(
  ExecutionContext& context, DataChunk& chunk, GlobalOperatorState& gstate_p,
  OperatorState& state_p) const {
  auto& gstate = downCast<TableInOutGlobalState>(gstate_p);
  auto& state = downCast<TableInOutLocalState>(state_p);
  if (!projected_input.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("FinalExecute not supported for project_input"));
  }
  TableFunctionInput data(bind_data.get(), state.local_state.get(),
                          gstate.global_state.get());
  return function.in_out_function_final(context, data, chunk);
}

}  // namespace duckdb
