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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/union.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/union/functions.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {
namespace {

struct UnionValueBindData : public FunctionData {
  UnionValueBindData() {}

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<UnionValueBindData>();
  }
  bool Equals(const FunctionData& other_p) const override { return true; }
};

void UnionValueFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  // Assign the new entries to the result vector
  UnionVector::GetMember(result, 0).Reference(args.data[0]);

  // Set the result tag vector to a constant value
  auto& tag_vector = UnionVector::GetTags(result);
  tag_vector.SetVectorType(VectorType::CONSTANT_VECTOR);
  ConstantVector::GetData<union_tag_t>(tag_vector)[0] = 0;
}

std::unique_ptr<FunctionData> UnionValueBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("union_value takes exactly one argument"));
  }
  child_list_t<LogicalType> union_members;
  union_members.emplace_back(input.GetArgumentName(0),
                             arguments[0]->GetReturnType());

  bound_function.SetReturnType(LogicalType::UNION(std::move(union_members)));
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

}  // namespace

ScalarFunction UnionValueFun::GetFunction() {
  ScalarFunction fun("union_value", {}, LogicalTypeId::UNION,
                     UnionValueFunction, UnionValueBind, nullptr, nullptr);
  fun.GetSignature().AddKwargs("kwargs", LogicalType::ANY);
  fun.GetProperties().SetRequiresExpressionNames(true);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetSerializeCallback(VariableReturnBindData::Serialize);
  fun.SetDeserializeCallback(VariableReturnBindData::Deserialize);
  return fun;
}

}  // namespace duckdb
