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

#include <absl/container/fixed_array.h>

#include <algorithm>

#include "iresearch/types/operator/add.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/planner/expression/cast.hpp"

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
  const auto row_count = args.size();
  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);
  D_ASSERT(new_sizes.GetType().id() == LogicalTypeId::UBIGINT);

  auto list_entries = lists.Values<list_entry_t>();
  auto new_size_entries = new_sizes.Values<uint64_t>();
  const auto& child_vector = ListVector::GetChild(lists);

  const bool has_default =
    args.ColumnCount() == 3 &&
    args.data[2].GetType().id() != LogicalTypeId::SQLNULL;
  const Vector* defaults = has_default ? &args.data[2] : nullptr;
  const auto& all_rows = *FlatVector::IncrementalSelectionVector();
  const auto* default_rows = &all_rows;
  if (defaults && defaults->GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    default_rows = &DictionaryVector::SelVector(*defaults);
    defaults = &DictionaryVector::Child(*defaults);
  }
  FlatVector::SetSize(result, row_count);
  auto result_entries = FlatVector::ScatterWriter<list_entry_t>(result);
  auto& target = ListVector::GetChildMutable(result);
  const bool nested = target.GetType().IsNested();
  const bool select_default =
    defaults && defaults->GetVectorType() != VectorType::CONSTANT_VECTOR;
  const bool scalar_default =
    defaults && !nested &&
    (!select_default || defaults->GetVectorType() == VectorType::FLAT_VECTOR);
  constexpr auto kScalarBatch = std::min<idx_t>(
    {STANDARD_VECTOR_SIZE, DEFAULT_STANDARD_VECTOR_SIZE, LIST_RESIZE_BATCH});
  const idx_t batch_size = scalar_default ? kScalarBatch : LIST_RESIZE_BATCH;
  idx_t total_child_size = target.size();
  idx_t max_padding = scalar_default && select_default ? kScalarBatch : 0;
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto list_entry = list_entries[row_idx];
    if (!list_entry.IsValid()) {
      result_entries.SetInvalid(row_idx);
      result_entries[row_idx] = {total_child_size, 0};
      continue;
    }
    auto new_size_entry = new_size_entries[row_idx];
    const auto size = new_size_entry.IsValid() ? new_size_entry.GetValue() : 0;
    result_entries[row_idx] = {total_child_size, size};
    total_child_size = AddOperatorOverflowCheck::Operation<idx_t, idx_t, idx_t>(
      total_child_size, size);
    if (select_default && !scalar_default) {
      const auto copied = std::min(size, list_entry.GetValue().length);
      max_padding = std::max(max_padding, size - copied);
    }
  }

  ListVector::SetListSize(result, total_child_size);
  auto* const nulls =
    !defaults && !nested ? &FlatVector::ValidityMutable(target) : nullptr;
  absl::FixedArray<sel_t, kScalarBatch> rows(
    std::min(max_padding, LIST_RESIZE_BATCH));
  const SelectionVector sel{select_default ? rows.data() : nullptr,
                            rows.size()};

  idx_t unchecked = 0;
  auto check_interrupt = [&](idx_t appended) {
    unchecked += appended;
    if (unchecked >= LIST_RESIZE_BATCH) {
      state.InterruptCheck();
      unchecked = 0;
    }
  };

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto [offset, remaining] = result_entries[row_idx];
    if (!remaining) {
      continue;
    }

    const auto& source_list = list_entries[row_idx].GetValue();
    const auto copy_count = std::min(source_list.length, remaining);
    target.Copy(child_vector, all_rows, source_list.offset, offset, copy_count);
    check_interrupt(copy_count);

    remaining -= copy_count;
    if (!remaining) {
      continue;
    }
    offset += copy_count;
    auto pad = [&](auto append) {
      while (remaining > 0) {
        const auto batch = std::min(remaining, batch_size);
        append(offset, batch);
        offset += batch;
        remaining -= batch;
        check_interrupt(batch);
      }
    };
    if (defaults) {
      if (select_default) {
        std::fill_n(rows.data(), std::min(remaining, batch_size),
                    UnsafeNumericCast<sel_t>(default_rows->get_index(row_idx)));
      }
      pad([&](idx_t start, idx_t count) {
        target.Copy(*defaults, sel, 0, start, count);
      });
    } else {
      pad([&](idx_t start, idx_t count) {
        for (idx_t i = 0; i < count; ++i) {
          if (nulls) {
            nulls->SetInvalid(start + i);
          } else {
            FlatVector::SetNull(target, start + i, true);
          }
        }
      });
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

  if (arguments[0]->GetReturnType().id() != LogicalTypeId::LIST) {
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
