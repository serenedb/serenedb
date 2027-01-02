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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static void ListZipFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  const auto count = args.size();
  std::vector<std::optional<VectorIterator<list_entry_t>>> input_lists;
  input_lists.reserve(args.ColumnCount());
  std::optional<VectorIterator<bool>> truncate_flag;
  for (idx_t i = 0; i < args.ColumnCount(); i++) {
    if (i + 1 == args.ColumnCount() &&
        args.data[i].GetType().id() == LogicalTypeId::BOOLEAN) {
      truncate_flag = args.data[i].Values<bool>();
    } else if (args.data[i].GetType().id() == LogicalTypeId::LIST &&
               ListVector::GetListSize(args.data[i]) != 0) {
      input_lists.emplace_back(args.data[i].Values<list_entry_t>());
    } else {
      input_lists.emplace_back(std::nullopt);
    }
  }
  const auto args_size = input_lists.size();

  FlatVector::SetSize(result, count);
  auto* entries = FlatVector::GetDataMutable<list_entry_t>(result);
  idx_t result_size = 0;
  for (idx_t row_idx = 0; row_idx < count; row_idx++) {
    bool truncate_to_shortest = false;
    if (truncate_flag) {
      auto& truncate_vector = *truncate_flag;
      auto truncate = truncate_vector[row_idx];
      if (truncate.IsValid()) {
        truncate_to_shortest = truncate.GetValue();
      }
    }

    idx_t len = truncate_to_shortest ? std::numeric_limits<idx_t>::max() : 0;
    for (const auto& input : input_lists) {
      idx_t curr_size = 0;
      if (input) {
        const auto list_entry = (*input)[row_idx];
        if (list_entry.IsValid()) {
          curr_size = list_entry.GetValue().length;
        }
      }

      len = truncate_to_shortest ? std::min(len, curr_size)
                                 : std::max(len, curr_size);
    }
    entries[row_idx] = {result_size, len};
    result_size += len;
  }

  ListVector::SetListSize(result, result_size);
  ListVector::Reserve(result, result_size);
  auto& result_struct = ListVector::GetChildMutable(result);
  auto& struct_entries = StructVector::GetEntries(result_struct);
  for (idx_t i = 0; i < args_size; i++) {
    auto& child = struct_entries[i];
    if (!input_lists[i]) {
      ConstantVector::SetNull(child, count_t(result_size));
      child.Flatten();
      continue;
    }
    const auto& input = *input_lists[i];
    SelectionVector selection(result_size);
    ValidityMask mask(result_size);
    for (idx_t row = 0; row < count; ++row) {
      const auto [offset, len] = entries[row];
      const auto entry = input[row];
      const auto list = entry.IsValid() ? entry.GetValue() : list_entry_t{0, 0};
      const auto copied = std::min(len, list.length);
      for (idx_t k = 0; k < copied; ++k) {
        selection.set_index(offset + k, list.offset + k);
      }
      for (idx_t k = copied; k < len; ++k) {
        mask.SetInvalid(offset + k);
        selection.set_index(offset + k, 0);
      }
    }
    child.Slice(ListVector::GetChild(args.data[i]), selection, result_size);
    child.Flatten();
    FlatVector::SetNulls(child, mask, result_size);
  }
}

static std::unique_ptr<FunctionData> ListZipBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  child_list_t<LogicalType> struct_children;

  // The last argument could be a flag to be set if we want a minimal list or a
  // maximal list
  idx_t size = arguments.size();
  if (size == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("Provide at least one argument to ",
                            bound_function.GetName().GetIdentifierName()));
  }
  if (arguments[size - 1]->GetReturnType().id() == LogicalTypeId::BOOLEAN) {
    if (--size == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("Provide at least one list argument to ",
                              bound_function.GetName().GetIdentifierName()));
    }
  }

  for (idx_t i = 0; i < size; i++) {
    auto& child = arguments[i];
    switch (child->GetReturnType().id()) {
      case LogicalTypeId::LIST:
      case LogicalTypeId::ARRAY:
        child =
          BoundCastExpression::AddArrayCastToList(context, std::move(child));
        struct_children.emplace_back(
          std::string(), ListType::GetChildType(child->GetReturnType()));
        break;
      case LogicalTypeId::SQLNULL:
        struct_children.emplace_back(std::string(), LogicalTypeId::SQLNULL);
        break;
      case LogicalTypeId::UNKNOWN:
        throw irs::ParameterNotResolved{};
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                        ERR_MSG("Parameter type needs to be List"));
    }
  }
  bound_function.SetReturnType(
    LogicalType::LIST(LogicalType::TUPLE(struct_children)));
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

ScalarFunction ListZipFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::LIST(LogicalTypeId::STRUCT),
                            ListZipFunction, ListZipBind);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
