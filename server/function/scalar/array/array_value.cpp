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

#include "iresearch/types/statistics/array.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/array.hpp"
#include "server/function/scalar/array/functions.hpp"
#include "server/function/scalar/list/interleave.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

void ArrayValueFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  D_ASSERT(result.GetType().id() == LogicalTypeId::ARRAY);
  D_ASSERT(args.ColumnCount() == ArrayType::GetSize(result.GetType()));

  InterleaveColumns(args, ArrayVector::GetChildMutable(result));
  if (args.AllConstant()) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }

  result.Verify();
}

std::unique_ptr<FunctionData> ArrayValueBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("array_value requires at least one argument"));
  }

  // construct return type
  LogicalType child_type = arguments[0]->GetReturnType();
  for (idx_t i = 1; i < arguments.size(); i++) {
    child_type = LogicalType::MaxLogicalType(context, child_type,
                                             arguments[i]->GetReturnType());
  }

  if (arguments.size() > ArrayType::MAX_ARRAY_SIZE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("Array size exceeds maximum allowed size"));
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

}  // namespace

ScalarFunction ArrayValueFun::GetFunction() {
  // the arguments and return types are actually set in the binder function
  ScalarFunction fun("array_value", {}, LogicalTypeId::ARRAY,
                     ArrayValueFunction, ArrayValueBind,
                     NestedValueStats<ArrayStats>);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
