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

#include "iresearch/common/helper.hpp"
#include "iresearch/common/string_map_set.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/function/scalar/list_functions.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

static constexpr idx_t LIST_INTERSECT_CHECK_ELEMENTS = 1 << 20;

static void ListIntersectFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  auto row_count = args.size();

  // Handle NULL return type case
  if (result.GetType() == LogicalType::SQLNULL) {
    ConstantVector::SetNull(result, count_t(row_count));
    return;
  }

  auto& l_vec = args.data[0];
  auto& r_vec = args.data[1];

  const auto l_size = ListVector::GetListSize(l_vec);
  const auto r_size = ListVector::GetListSize(r_vec);

  auto& l_child = ListVector::GetChildMutable(l_vec);
  auto& r_child = ListVector::GetChildMutable(r_vec);

  auto l_entries = l_vec.Values<list_entry_t>();
  auto r_entries = r_vec.Values<list_entry_t>();

  Vector l_sortkey_vec(LogicalType::BLOB, l_size);
  Vector r_sortkey_vec(LogicalType::BLOB, r_size);

  const OrderModifiers order_modifiers(OrderType::ASCENDING,
                                       OrderByNullType::NULLS_LAST);

  CreateSortKeyHelpers::CreateSortKey(l_child, order_modifiers, l_sortkey_vec);
  CreateSortKeyHelpers::CreateSortKey(r_child, order_modifiers, r_sortkey_vec);

  const auto l_sortkey_ptr = l_sortkey_vec.Values<string_t>();
  const auto r_sortkey_ptr = r_sortkey_vec.Values<string_t>();
  auto l_validity = l_child.Validity();
  auto r_validity = r_child.Validity();

  irs::containers::FlatHashMap<string_t, idx_t, StringHash> hashed;
  idx_t unchecked = 0;
  auto check = [&] {
    if (++unchecked == LIST_INTERSECT_CHECK_ELEMENTS) {
      state.InterruptCheck();
      unchecked = 0;
    }
  };

  const auto result_offset = ListVector::GetListSize(result);
  std::vector<sel_t> result_rows;
  auto result_data = FlatVector::Writer<list_entry_t>(result, row_count);
  for (idx_t i = 0; i < row_count; i++) {
    auto l_entry = l_entries[i];
    auto r_entry = r_entries[i];

    if (!l_entry.IsValid()) {
      result_data.WriteNull();
      continue;
    }

    const auto row_start = result_rows.size();
    if (!r_entry.IsValid()) {
      result_data.WriteValue(list_entry_t(result_offset + row_start, 0));
      continue;
    }

    const auto& l_list = l_entry.GetValue();
    const auto& r_list = r_entry.GetValue();

    if (l_list.length == 0 || r_list.length == 0) {
      result_data.WriteValue(list_entry_t(result_offset + row_start, 0));
      continue;
    }

    hashed.clear();

    // Choose which side to hash and which to iterate
    const bool use_l_for_hash = l_list.length <= r_list.length;
    const auto& hash_list = use_l_for_hash ? l_list : r_list;
    const auto& iter_list = use_l_for_hash ? r_list : l_list;
    const auto& hash_fmt = use_l_for_hash ? l_validity : r_validity;
    const auto& iter_fmt = use_l_for_hash ? r_validity : l_validity;
    const auto& hash_keys = use_l_for_hash ? l_sortkey_ptr : r_sortkey_ptr;
    const auto& iter_keys = use_l_for_hash ? r_sortkey_ptr : l_sortkey_ptr;

    for (idx_t j = 0; j < hash_list.length; j++) {
      check();
      const idx_t h_idx = hash_list.offset + j;
      if (!hash_fmt.IsValid(h_idx)) {
        // value is NULL - skip
        continue;
      }
      hashed.insert_or_assign(hash_keys.GetValueUnsafe(h_idx), h_idx);
    }

    // Iterate the chosen side, but ALWAYS emit a LEFT index
    for (idx_t j = 0; j < iter_list.length; j++) {
      check();
      const idx_t it_idx = iter_list.offset + j;
      if (!iter_fmt.IsValid(it_idx)) {
        // value is NULL - skip
        continue;
      }
      auto entry = hashed.find(iter_keys.GetValueUnsafe(it_idx));
      if (entry == hashed.end() || entry->second == DConstants::INVALID_INDEX) {
        continue;
      }
      const idx_t emit_left_idx = use_l_for_hash ? entry->second : it_idx;
      entry->second = DConstants::INVALID_INDEX;

      result_rows.push_back(UnsafeNumericCast<sel_t>(emit_left_idx));
    }

    result_data.WriteValue(
      list_entry_t(result_offset + row_start, result_rows.size() - row_start));
  }
  ListVector::Append(result, l_child,
                     SelectionVector(result_rows.data(), result_rows.size()),
                     result_rows.size());
}
static std::unique_ptr<FunctionData> ListIntersectBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  D_ASSERT(input.GetBoundFunction().GetArguments().size() == 2);
  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
  arguments[1] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[1]));
  return nullptr;
}

ScalarFunction ListIntersectFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::LIST(LogicalType::TEMPLATE("T")),
                            ListIntersectFunction, ListIntersectBind);
  fun.GetSignature()
    .AddParameter("list1", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("list2", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
