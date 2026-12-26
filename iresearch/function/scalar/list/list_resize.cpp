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

#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/scalar/list_functions.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"

namespace duckdb {

static constexpr idx_t LIST_RESIZE_BATCH = 1 << 20;

static void ListResizeFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  // Early-out, if the return value is a constant NULL.
  if (result.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }

  const auto& lists = args.data[0];
  const auto& new_sizes = args.data[1];
  auto row_count = args.size();
  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);
  D_ASSERT(new_sizes.GetType().id() == LogicalTypeId::UBIGINT);

  auto list_entries = lists.Values<list_entry_t>();
  auto new_size_entries = new_sizes.Values<uint64_t>();
  auto& child_vector = ListVector::GetChild(lists);

  // Sum up the total child capacity
  idx_t total_child_size = 0;
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto list_entry = list_entries[row_idx];
    auto new_size_entry = new_size_entries[row_idx];
    if (list_entry.IsValid() && new_size_entry.IsValid()) {
      total_child_size =
        AddOperatorOverflowCheck::Operation<idx_t, idx_t, idx_t>(
          total_child_size, new_size_entry.GetValue());
    }
  }

  bool has_default_vector =
    args.ColumnCount() == 3 &&
    args.data[2].GetType().id() != LogicalTypeId::SQLNULL;

  ListVector::Reserve(result, total_child_size);
  auto result_entries = FlatVector::Writer<list_entry_t>(result, row_count);

  idx_t unchecked = 0;
  auto check_interrupt = [&](idx_t appended) {
    unchecked += appended;
    if (unchecked >= LIST_RESIZE_BATCH) {
      state.InterruptCheck();
      unchecked = 0;
    }
  };

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto list_entry = list_entries[row_idx];
    // Set to NULL, if the list is NULL.
    if (!list_entry.IsValid()) {
      result_entries.WriteNull();
      continue;
    }

    auto new_size_entry = new_size_entries[row_idx];
    const idx_t new_size =
      new_size_entry.IsValid() ? new_size_entry.GetValue() : 0;

    // If new_size >= length, then we copy [0, length) values.
    // If new_size < length, then we copy [0, new_size) values.
    const auto& source_list = list_entry.GetValue();
    const auto copy_count = std::min<idx_t>(source_list.length, new_size);

    auto list = result_entries.WriteDynamicList();
    list.Append(child_vector, *FlatVector::IncrementalSelectionVector(),
                source_list.offset + copy_count, source_list.offset,
                copy_count);
    check_interrupt(copy_count);

    if (copy_count >= new_size) {
      continue;
    }
    idx_t remaining = new_size - copy_count;

    // if a default value is provided fill the list with the default value
    if (has_default_vector) {
      const auto batch_size = std::min(remaining, LIST_RESIZE_BATCH);
      SelectionVector sel(batch_size);
      for (idx_t j = 0; j < batch_size; j++) {
        sel.set_index(j, row_idx);
      }
      const auto& default_vector = args.data[2];
      while (remaining > 0) {
        const auto batch = std::min(remaining, LIST_RESIZE_BATCH);
        list.Append(default_vector, sel, args.size(), 0, batch);
        remaining -= batch;
        check_interrupt(batch);
      }
      continue;
    }

    // Fill the remaining space with NULL.
    while (remaining > 0) {
      const auto batch = std::min(remaining, LIST_RESIZE_BATCH);
      list.AppendNulls(batch);
      remaining -= batch;
      check_interrupt(batch);
    }
  }
}

static std::unique_ptr<FunctionData> ListResizeBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2 || arguments.size() == 3);
  bound_function.GetArguments()[1] = LogicalType::UBIGINT;

  // If the first argument is an array, cast it to a list.
  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));

  // Early-out, if the first argument is a constant NULL.
  if (arguments[0]->GetReturnType() == LogicalType::SQLNULL) {
    bound_function.GetArguments()[0] = LogicalType::SQLNULL;
    bound_function.SetReturnType(LogicalType::SQLNULL);
    return std::make_unique<VariableReturnBindData>(
      bound_function.GetReturnType());
  }

  // Early-out, if the first argument is a prepared statement.
  if (arguments[0]->GetReturnType() == LogicalType::UNKNOWN) {
    bound_function.SetReturnType(arguments[0]->GetReturnType());
    return std::make_unique<VariableReturnBindData>(
      bound_function.GetReturnType());
  }

  // Attempt implicit casting, if the default type does not match list the list
  // child type.
  if (bound_function.GetArguments().size() == 3 &&
      ListType::GetChildType(arguments[0]->GetReturnType()) !=
        arguments[2]->GetReturnType() &&
      arguments[2]->GetReturnType() != LogicalTypeId::SQLNULL) {
    bound_function.GetArguments()[2] =
      ListType::GetChildType(arguments[0]->GetReturnType());
  }

  bound_function.SetReturnType(arguments[0]->GetReturnType());
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

ScalarFunctionSet ListResizeFun::GetFunctions() {
  ScalarFunction simple_fun({}, LogicalType::LIST(LogicalTypeId::ANY),
                            ListResizeFunction, ListResizeBind);
  simple_fun.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalTypeId::ANY))
    .AddParameter("size", LogicalTypeId::ANY);
  simple_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  simple_fun.SetFallible();
  ScalarFunction default_value_fun({}, LogicalType::LIST(LogicalTypeId::ANY),
                                   ListResizeFunction, ListResizeBind);
  default_value_fun.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalTypeId::ANY))
    .AddParameter("size", LogicalTypeId::ANY)
    .AddParameter("value", LogicalTypeId::ANY);
  default_value_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  default_value_fun.SetFallible();
  ScalarFunctionSet list_resize_set("list_resize");
  list_resize_set.AddFunction(simple_fun);
  list_resize_set.AddFunction(default_value_fun);
  return list_resize_set;
}

}  // namespace duckdb
