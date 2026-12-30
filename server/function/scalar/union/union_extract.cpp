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

#include "server/function/scalar/struct/utils.hpp"
#include "server/function/scalar/union/functions.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {
namespace {

std::unique_ptr<FunctionData> UnionExtractBind(BindScalarFunctionInput& input) {
  const auto type = input.GetArguments()[0]->GetReturnType().id();
  if (type == LogicalTypeId::UNKNOWN) {
    throw ParameterNotResolvedException();
  }
  if (type != LogicalTypeId::UNION) {
    throw BinderException("union_extract can only take a union parameter");
  }
  // the members follow the tag
  return BindNamedField(input, "union", 1);
}

}  // namespace

ScalarFunction UnionExtractFun::GetFunction() {
  // the arguments and return types are actually set in the binder function
  ScalarFunction fun({}, LogicalType::ANY, ExtractFieldFunction,
                     UnionExtractBind);
  fun.GetSignature()
    .AddParameter("union", LogicalTypeId::UNION)
    .AddParameter("tag", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
