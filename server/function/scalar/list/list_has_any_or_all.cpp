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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/function/lambda_functions.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/planner/expression/cast.hpp"

namespace duckdb {

static constexpr idx_t LIST_HAS_CHECK_ELEMENTS = 1 << 20;

static void ListHasAnyFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto& l_vec = args.data[0];
  auto& r_vec = args.data[1];

  if (ListType::GetChildType(l_vec.GetType()) == LogicalType::SQLNULL ||
      ListType::GetChildType(r_vec.GetType()) == LogicalType::SQLNULL) {
    BinaryExecutor::Execute<list_entry_t, list_entry_t, bool>(
      l_vec, r_vec, result,
      [](const list_entry_t&, const list_entry_t&) { return false; });
    return;
  }

  const auto l_size = ListVector::GetListSize(l_vec);
  const auto r_size = ListVector::GetListSize(r_vec);

  auto& l_child = ListVector::GetChildMutable(l_vec);
  auto& r_child = ListVector::GetChildMutable(r_vec);

  // Setup unified formats for the list elements
  UnifiedVectorFormat l_child_format;
  UnifiedVectorFormat r_child_format;

  l_child.ToUnifiedFormat(l_child_format);
  r_child.ToUnifiedFormat(r_child_format);

  // Create the sort keys for the list elements
  Vector l_sortkey_vec(LogicalType::BLOB, l_size);
  Vector r_sortkey_vec(LogicalType::BLOB, r_size);

  const OrderModifiers order_modifiers;

  CreateSortKeyHelpers::CreateSortKey(l_child, order_modifiers, l_sortkey_vec);
  CreateSortKeyHelpers::CreateSortKey(r_child, order_modifiers, r_sortkey_vec);

  const auto l_sortkey_ptr = FlatVector::GetData<string_t>(l_sortkey_vec);
  const auto r_sortkey_ptr = FlatVector::GetData<string_t>(r_sortkey_vec);

  irs::containers::FlatHashSet<string_t, StringHash> set;
  idx_t unchecked = 0;
  auto check = [&] {
    if (++unchecked == LIST_HAS_CHECK_ELEMENTS) {
      state.InterruptCheck();
      unchecked = 0;
    }
  };

  BinaryExecutor::Execute<list_entry_t, list_entry_t, bool>(
    l_vec, r_vec, result,
    [&](const list_entry_t& l_list, const list_entry_t& r_list) {
      // Short circuit if either list is empty
      if (l_list.length == 0 || r_list.length == 0) {
        return false;
      }

      auto build_list = l_list;
      auto probe_list = r_list;

      auto build_data = l_sortkey_ptr;
      auto probe_data = r_sortkey_ptr;

      auto build_format = &l_child_format;
      auto probe_format = &r_child_format;

      // Use the smaller list to build the set
      if (r_list.length < l_list.length) {
        build_list = r_list;
        probe_list = l_list;

        build_data = r_sortkey_ptr;
        probe_data = l_sortkey_ptr;

        build_format = &r_child_format;
        probe_format = &l_child_format;
      }

      // Reset the set
      set.clear();

      // Build the set
      for (auto idx = build_list.offset;
           idx < build_list.offset + build_list.length; idx++) {
        check();
        const auto entry_idx = build_format->sel->get_index(idx);
        if (build_format->validity.RowIsValid(entry_idx)) {
          set.insert(build_data[idx]);
        }
      }
      // Probe the set
      for (auto idx = probe_list.offset;
           idx < probe_list.offset + probe_list.length; idx++) {
        check();
        const auto entry_idx = probe_format->sel->get_index(idx);
        if (probe_format->validity.RowIsValid(entry_idx) &&
            set.find(probe_data[idx]) != set.end()) {
          return true;
        }
      }
      return false;
    });
}

static void ListHasAllFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  const auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  const auto swap = func_expr.Function().GetName() == "<@";

  auto& l_vec = args.data[swap ? 1 : 0];
  auto& r_vec = args.data[swap ? 0 : 1];

  if (ListType::GetChildType(l_vec.GetType()) == LogicalType::SQLNULL &&
      ListType::GetChildType(r_vec.GetType()) == LogicalType::SQLNULL) {
    BinaryExecutor::Execute<list_entry_t, list_entry_t, bool>(
      l_vec, r_vec, result,
      [](const list_entry_t&, const list_entry_t&) { return true; });
    return;
  }

  const auto l_size = ListVector::GetListSize(l_vec);
  const auto r_size = ListVector::GetListSize(r_vec);

  auto& l_child = ListVector::GetChildMutable(l_vec);
  auto& r_child = ListVector::GetChildMutable(r_vec);

  // Setup unified formats for the list elements
  UnifiedVectorFormat build_format;
  UnifiedVectorFormat probe_format;

  l_child.ToUnifiedFormat(build_format);
  r_child.ToUnifiedFormat(probe_format);

  // Create the sort keys for the list elements
  Vector l_sortkey_vec(LogicalType::BLOB, l_size);
  Vector r_sortkey_vec(LogicalType::BLOB, r_size);

  const OrderModifiers order_modifiers;

  CreateSortKeyHelpers::CreateSortKey(l_child, order_modifiers, l_sortkey_vec);
  CreateSortKeyHelpers::CreateSortKey(r_child, order_modifiers, r_sortkey_vec);

  const auto build_data = FlatVector::GetData<string_t>(l_sortkey_vec);
  const auto probe_data = FlatVector::GetData<string_t>(r_sortkey_vec);

  irs::containers::FlatHashSet<string_t, StringHash> set;
  idx_t unchecked = 0;
  auto check = [&] {
    if (++unchecked == LIST_HAS_CHECK_ELEMENTS) {
      state.InterruptCheck();
      unchecked = 0;
    }
  };

  BinaryExecutor::Execute<list_entry_t, list_entry_t, bool>(
    l_vec, r_vec, result,
    [&](const list_entry_t& build_list, const list_entry_t& probe_list) {
      // Short circuit if the probe list is empty
      if (probe_list.length == 0) {
        return true;
      }

      // Reset the set
      set.clear();

      // Build the set
      for (auto idx = build_list.offset;
           idx < build_list.offset + build_list.length; idx++) {
        check();
        const auto entry_idx = build_format.sel->get_index(idx);
        if (build_format.validity.RowIsValid(entry_idx)) {
          set.insert(build_data[idx]);
        }
      }

      // Probe the set
      for (auto idx = probe_list.offset;
           idx < probe_list.offset + probe_list.length; idx++) {
        check();
        const auto entry_idx = probe_format.sel->get_index(idx);
        if (probe_format.validity.RowIsValid(entry_idx) &&
            set.find(probe_data[idx]) == set.end()) {
          return false;
        }
      }
      return true;
    });
}

ScalarFunction ListHasAnyFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::BOOLEAN, ListHasAnyFunction);
  fun.GetSignature()
    .AddParameter("list1", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("list2", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  return fun;
}

ScalarFunction ListHasAllFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::BOOLEAN, ListHasAllFunction);
  fun.GetSignature()
    .AddParameter("list1", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("list2", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  return fun;
}

}  // namespace duckdb
