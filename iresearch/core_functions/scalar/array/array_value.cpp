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

#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/scalar/array_functions.hpp"
#include "iresearch/function/scalar/nested_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/array_stats.hpp"

namespace duckdb {
namespace {

void ArrayValueFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  auto array_type = result.GetType();

  D_ASSERT(array_type.id() == LogicalTypeId::ARRAY);
  D_ASSERT(args.ColumnCount() == ArrayType::GetSize(array_type));

  auto& child_type = ArrayType::GetChildType(array_type);

  result.SetVectorType(VectorType::CONSTANT_VECTOR);
  for (idx_t i = 0; i < args.ColumnCount(); i++) {
    if (args.data[i].GetVectorType() != VectorType::CONSTANT_VECTOR) {
      result.SetVectorType(VectorType::FLAT_VECTOR);
    }
  }

  auto num_rows = args.size();
  auto num_columns = args.ColumnCount();

  auto& child = ArrayVector::GetChildMutable(result);

  const auto total = num_rows * num_columns;
  Vector staged(child_type, std::max<idx_t>(total, 1));
  for (auto& column : args.data) {
    if (column.GetType() == child_type) {
      staged.Append(column, num_rows, VectorAppendMode::ALLOW_RESIZE);
    } else {
      Vector cast(child_type, num_rows);
      std::string error;
      if (!VectorOperations::DefaultTryCast(column, cast, num_rows, &error)) {
        throw InvalidInputException("Failed to cast value: %s", error);
      }
      staged.Append(cast, num_rows, VectorAppendMode::ALLOW_RESIZE);
    }
  }
  SelectionVector interleave(std::max<idx_t>(total, 1));
  for (idx_t i = 0; i < num_rows; i++) {
    for (idx_t j = 0; j < num_columns; j++) {
      interleave.set_index(i * num_columns + j, j * num_rows + i);
    }
  }
  VectorOperations::Copy(staged, child, interleave, total, 0, 0);

  result.Verify();
}

std::unique_ptr<FunctionData> ArrayValueBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments.empty()) {
    throw InvalidInputException("array_value requires at least one argument");
  }

  // construct return type
  LogicalType child_type = arguments[0]->GetReturnType();
  for (idx_t i = 1; i < arguments.size(); i++) {
    child_type = LogicalType::MaxLogicalType(context, child_type,
                                             arguments[i]->GetReturnType());
  }

  if (arguments.size() > ArrayType::MAX_ARRAY_SIZE) {
    throw OutOfRangeException("Array size exceeds maximum allowed size");
  }

  // Cast all arguments to the common child type so that execution and
  // statistics see matching types.
  auto& function_args = bound_function.GetArguments();
  function_args.clear();
  function_args.reserve(arguments.size());
  for (idx_t i = 0; i < arguments.size(); i++) {
    function_args.push_back(child_type);
  }

  bound_function.SetReturnType(
    LogicalType::ARRAY(child_type, arguments.size()));
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

std::unique_ptr<BaseStatistics> ArrayValueStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;
  auto list_stats = ArrayStats::CreateEmpty(expr.GetReturnType());
  auto& list_child_stats = ArrayStats::GetChildStats(list_stats);
  for (idx_t i = 0; i < child_stats.size(); i++) {
    list_child_stats.Merge(child_stats[i]);
  }
  list_stats.SetHasNoNullFast();
  return list_stats.ToUnique();
}

}  // namespace

ScalarFunction ArrayValueFun::GetFunction() {
  // the arguments and return types are actually set in the binder function
  ScalarFunction fun("array_value", {}, LogicalTypeId::ARRAY,
                     ArrayValueFunction, ArrayValueBind, ArrayValueStats);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
