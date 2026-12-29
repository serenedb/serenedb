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

#include <utility>

#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/statistics/list.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/parser/tableref/at_clause.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

template<typename T>
void TemplatedPopulateChild(DataChunk& args, Vector& result) {
  const auto column_count = args.ColumnCount();
  const auto row_count = args.size();

  D_ASSERT(result.GetVectorType() == VectorType::FLAT_VECTOR);
  auto result_data = FlatVector::Writer<T>(result, row_count * column_count);
  auto unified_format = args.ToUnifiedFormat();
  for (idx_t row = 0; row < row_count; row++) {
    for (idx_t col = 0; col < column_count; col++) {
      auto input_idx = unified_format[col].sel->get_index(row);
      if (!unified_format[col].validity.RowIsValid(input_idx)) {
        result_data.WriteNull();
        continue;
      }
      const auto input_data =
        UnifiedVectorFormat::GetData<T>(unified_format[col]);
      result_data.WriteValue(input_data[input_idx]);
    }
  }
}

void PopulateChildFallback(DataChunk& args, Vector& result) {
  auto& child_type = ListType::GetChildType(result.GetType());
  const auto row_count = args.size();
  const auto column_count = args.ColumnCount();
  const auto total = row_count * column_count;
  Vector staged(child_type, std::max<idx_t>(total, 1));
  for (auto& column : args.data) {
    if (column.GetType() == child_type) {
      staged.Append(column, row_count, VectorAppendMode::ALLOW_RESIZE);
    } else {
      Vector cast(child_type, row_count);
      std::string error;
      if (!VectorOperations::DefaultTryCast(column, cast, row_count, &error)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                        ERR_MSG("Failed to cast value: ", error));
      }
      staged.Append(cast, row_count, VectorAppendMode::ALLOW_RESIZE);
    }
  }
  SelectionVector interleave(std::max<idx_t>(total, 1));
  for (idx_t row = 0; row < row_count; row++) {
    for (idx_t col = 0; col < column_count; col++) {
      interleave.set_index(row * column_count + col, col * row_count + row);
    }
  }
  const auto offset = ListVector::GetListSize(result);
  ListVector::Append(result, staged, interleave, total);
  auto result_data = FlatVector::Writer<list_entry_t>(result, row_count);
  for (idx_t row = 0; row < row_count; row++) {
    result_data.WriteValue(
      list_entry_t(offset + row * column_count, column_count));
  }
}

void ListFunction(DataChunk& args, Vector& result);
bool StructFunction(DataChunk& args, Vector& result);

bool PopulateChild(DataChunk& args, Vector& result) {
  switch (result.GetType().InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      TemplatedPopulateChild<int8_t>(args, result);
      break;
    case PhysicalType::INT16:
      TemplatedPopulateChild<int16_t>(args, result);
      break;
    case PhysicalType::INT32:
      TemplatedPopulateChild<int32_t>(args, result);
      break;
    case PhysicalType::INT64:
      TemplatedPopulateChild<int64_t>(args, result);
      break;
    case PhysicalType::UINT8:
      TemplatedPopulateChild<uint8_t>(args, result);
      break;
    case PhysicalType::UINT16:
      TemplatedPopulateChild<uint16_t>(args, result);
      break;
    case PhysicalType::UINT32:
      TemplatedPopulateChild<uint32_t>(args, result);
      break;
    case PhysicalType::UINT64:
      TemplatedPopulateChild<uint64_t>(args, result);
      break;
    case PhysicalType::INT128:
      TemplatedPopulateChild<hugeint_t>(args, result);
      break;
    case PhysicalType::UINT128:
      TemplatedPopulateChild<uhugeint_t>(args, result);
      break;
    case PhysicalType::FLOAT:
      TemplatedPopulateChild<float>(args, result);
      break;
    case PhysicalType::DOUBLE:
      TemplatedPopulateChild<double>(args, result);
      break;
    case PhysicalType::INTERVAL:
      TemplatedPopulateChild<interval_t>(args, result);
      break;
    case PhysicalType::VARCHAR:
      TemplatedPopulateChild<string_t>(args, result);
      break;
    case PhysicalType::LIST:
      ListFunction(args, result);
      break;
    case PhysicalType::STRUCT:
      return StructFunction(args, result);
    case PhysicalType::UNKNOWN:
    case PhysicalType::INVALID:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Cannot create a list of types ", result.GetType().ToString(),
                " - an explicit cast is required"));
    default:
      // execute the fallback instead, which requires the parent result
      return false;
  }
  return true;
}

void ListFunction(DataChunk& args, Vector& result) {
  const idx_t column_count = args.ColumnCount();

  std::vector<idx_t> col_offsets;
  idx_t offset_sum = 0;
  for (idx_t col = 0; col < column_count; col++) {
    col_offsets.push_back(offset_sum);
    auto& list = args.data[col];
    const auto length = ListVector::GetListSize(list);
    offset_sum += length;
  }

  ListVector::Reserve(result, offset_sum);

  // The result vector is [[a], [b], ...], result_child is [a, b, ...].
  auto& result_child = ListVector::GetChildMutable(result);

  auto unified_format = args.ToUnifiedFormat();
  std::vector<const list_entry_t*> col_data;
  for (idx_t col = 0; col < column_count; col++) {
    auto& list = args.data[col];
    col_data.push_back(
      UnifiedVectorFormat::GetData<list_entry_t>(unified_format[col]));

    const auto length = ListVector::GetListSize(list);
    if (length == 0) {
      continue;
    }
    auto& child_vector = ListVector::GetChildMutable(list);
    VectorOperations::Copy(child_vector, result_child, length, 0,
                           col_offsets[col]);
  }

  D_ASSERT(result.GetVectorType() == VectorType::FLAT_VECTOR);

  auto result_data =
    FlatVector::Writer<list_entry_t>(result, args.size() * column_count);
  for (idx_t row = 0; row < args.size(); row++) {
    for (idx_t col = 0; col < column_count; col++) {
      const auto input_idx = unified_format[col].sel->get_index(row);
      if (!unified_format[col].validity.RowIsValid(input_idx)) {
        result_data.WriteNull();
        continue;
      }
      const auto input = col_data[col][input_idx];
      const auto length = input.length;
      const auto offset = col_offsets[col] + input.offset;
      result_data.WriteValue(list_entry_t(offset, length));
    }
  }
  ListVector::SetListSize(result, offset_sum);
}

bool StructFunction(DataChunk& args, Vector& result) {
  const idx_t column_count = args.ColumnCount();
  auto& result_members = StructVector::GetEntries(result);

  for (idx_t member_idx = 0; member_idx < result_members.size(); member_idx++) {
    // Same type for each column's member.
    std::vector<LogicalType> types;
    const auto member_type = result_members[member_idx].GetType();
    for (idx_t col = 0; col < column_count; col++) {
      types.push_back(member_type);
    }

    DataChunk chunk;
    chunk.InitializeEmpty(types);
    for (idx_t col = 0; col < column_count; col++) {
      auto& struct_vector = args.data[col];
      if (struct_vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
          DictionaryVector::Child(struct_vector).GetVectorType() ==
            VectorType::FLAT_VECTOR) {
        auto& dictionary_members =
          StructVector::GetEntries(DictionaryVector::Child(struct_vector));
        chunk.data[col].Slice(dictionary_members[member_idx],
                              DictionaryVector::SelVector(struct_vector),
                              args.size());
        continue;
      }
      if (struct_vector.GetVectorType() != VectorType::CONSTANT_VECTOR) {
        struct_vector.Flatten();
      }
      auto& struct_vector_members = StructVector::GetEntries(struct_vector);
      chunk.data[col].Reference(struct_vector_members[member_idx]);
    }

    if (!PopulateChild(chunk, result_members[member_idx])) {
      return false;
    }
  }

  // Set the top level result validity
  auto& result_validity = FlatVector::ValidityMutable(result);
  for (idx_t col = 0; col < column_count; col++) {
    const auto validity = args.data[col].Validity();
    if (!validity.CanHaveNull()) {
      continue;
    }
    for (idx_t row = 0; row < args.size(); row++) {
      if (!validity.IsValid(row)) {
        result_validity.SetInvalid(row * column_count + col);
      }
    }
  }

  return true;
}

void ListValueFunction(DataChunk& args, ExpressionState& state,
                       Vector& result) {
  D_ASSERT(result.GetType().id() == LogicalTypeId::LIST);

  if (args.ColumnCount() == 0) {
    // Early out because the result is a constant empty list.
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    auto result_data = ConstantVector::GetData<list_entry_t>(result);
    result_data[0].length = 0;
    result_data[0].offset = 0;
    return;
  }

  if (args.ColumnCount() == 1 &&
      args.data[0].GetType() == ListType::GetChildType(result.GetType())) {
    ListVector::SetListSize(result, 0);
    ListVector::Append(result, args.data[0], args.size());
    auto result_data = FlatVector::Writer<list_entry_t>(result, args.size());
    for (idx_t row = 0; row < args.size(); row++) {
      result_data.WriteValue(list_entry_t(row, 1));
    }
    return;
  }

  ListVector::Reserve(result, args.size() * args.ColumnCount());
  auto& result_child = ListVector::GetChildMutable(result);

  if (!PopulateChild(args, result_child)) {
    PopulateChildFallback(args, result);
  }

  const idx_t column_count = args.ColumnCount();
  auto result_data = FlatVector::Writer<list_entry_t>(result, args.size());
  for (idx_t row = 0; row < args.size(); row++) {
    result_data.WriteValue(list_entry_t(row * column_count, column_count));
  }
  ListVector::SetListSize(result, column_count * args.size());
}

std::unique_ptr<FunctionData> UnpivotBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  // collect names and deconflict, construct return type
  LogicalType child_type =
    arguments.empty()
      ? LogicalType::SQLNULL
      : ExpressionBinder::GetExpressionReturnType(*arguments[0]);
  for (idx_t i = 1; i < arguments.size(); i++) {
    auto arg_type = ExpressionBinder::GetExpressionReturnType(*arguments[i]);
    if (!LogicalType::TryGetMaxLogicalType(context, child_type, arg_type,
                                           child_type)) {
      std::string list_arguments = "Full list: ";
      idx_t error_index = list_arguments.size();
      for (idx_t k = 0; k < arguments.size(); k++) {
        if (k > 0) {
          list_arguments += ", ";
        }
        if (k == i) {
          error_index = list_arguments.size();
        }
        absl::StrAppend(&list_arguments, arguments[k]->ToString(), " ",
                        arguments[k]->GetReturnType().ToString());
      }
      auto error = absl::StrCat(
        "Cannot unpivot columns of types ", child_type.ToString(), " and ",
        arg_type.ToString(), " - an explicit cast is required");
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG(MessageAt(list_arguments, error, error_index, 0, false)),
        CURSOR_POS(*arguments[i]));
    }
  }
  child_type = LogicalType::NormalizeType(child_type);

  auto& function_args = bound_function.GetArguments();
  function_args.clear();
  function_args.reserve(arguments.size());
  for (idx_t i = 0; i < arguments.size(); i++) {
    function_args.push_back(child_type);
  }
  bound_function.SetReturnType(LogicalType::LIST(child_type));
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

std::unique_ptr<BaseStatistics> ListValueStats(ClientContext& context,
                                               FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  auto list_stats = ListStats::CreateEmpty(expr.GetReturnType());
  auto& list_child_stats = ListStats::GetChildStats(list_stats);
  for (idx_t i = 0; i < child_stats.size(); i++) {
    list_child_stats.Merge(child_stats[i]);
  }
  list_stats.SetHasNoNullFast();
  return list_stats.ToUnique();
}

}  // namespace

//! The arguments are cast to the child type of the list at execution time - if
//! any of those casts can throw the function is fallible
std::unique_ptr<FunctionData> ListValueBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& child_type = ListType::GetChildType(bound_function.GetReturnType());
  for (auto& argument : input.GetArguments()) {
    auto argument_type = ExpressionBinder::GetExpressionReturnType(*argument);
    if (BoundCastExpression::CastCanThrow(argument_type, child_type, false)) {
      bound_function.SetFallible();
      break;
    }
  }
  return nullptr;
}

ScalarFunctionSet ListValueFun::GetFunctions() {
  ScalarFunctionSet set("list_value");

  // Overload for 0 arguments, which returns an empty list.
  ScalarFunction empty_fun({}, LogicalType::LIST(LogicalType::SQLNULL),
                           ListValueFunction, nullptr, ListValueStats);
  set.AddFunction(empty_fun);

  // Overload for 1 + N arguments, which returns a list of the arguments.
  auto element_type = LogicalType::TEMPLATE("T");
  ScalarFunction value_fun({element_type}, LogicalType::LIST(element_type),
                           ListValueFunction, ListValueBind, ListValueStats);
  value_fun.GetSignature().GetParameter(0).SetName("value");
  value_fun.GetSignature().AddArgs("args", element_type);
  value_fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  set.AddFunction(value_fun);

  return set;
}

ScalarFunction UnpivotListFun::GetFunction() {
  ScalarFunction fun("unpivot_list", {}, LogicalTypeId::LIST, ListValueFunction,
                     UnpivotBind, ListValueStats);
  fun.GetSignature().AddArgs("args", LogicalTypeId::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
