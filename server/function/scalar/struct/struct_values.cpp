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
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/nested_functions.hpp"  // VariableReturnBindData
#include "server/function/scalar/struct/functions.hpp"

namespace duckdb {

static void StructValuesFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  D_ASSERT(args.ColumnCount() == 1);
  const auto& input = args.data[0];
  const idx_t count = args.size();

  auto& input_children = StructVector::GetEntries(input);
  auto& result_children = StructVector::GetEntries(result);
  D_ASSERT(result_children.size() == input_children.size());

  // UnnamedStruct vector and Struct vector are actually the same underneath, so
  // we can just reference the children
  if (input.GetType().id() == LogicalTypeId::TUPLE) {
    result.Reference(input);
    return;
  }

  // We would use result.Reference(input) also for this case,
  // but that function asserts that the logical types are the same
  for (idx_t i = 0; i < input_children.size(); i++) {
    result_children[i].Reference(input_children[i]);
  }

  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(input)) {
      ConstantVector::SetNull(result, count_t(count));
    }
  } else {
    // set only the struct buffer's type - do not propagate to children
    // since children reference external vectors (input children) that may have
    // incompatible buffer types
    result.BufferMutable().SetVectorTypeOnly(VectorType::FLAT_VECTOR);

    // Make result validity to mirror input's nulls
    auto validity_entries = input.Validity();

    if (validity_entries.CanHaveNull()) {
      auto& validity = FlatVector::ValidityMutable(result);

      for (idx_t i = 0; i < count; i++) {
        if (!validity_entries.IsValid(i)) {
          validity.SetInvalid(i);
        }
      }
    }
  }
}

// Ensure input is a STRUCT, set return type to an unnamed STRUCT with same
// child types
static std::unique_ptr<FunctionData> StructValuesBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  const auto arg_type = arguments[0]->GetReturnType();
  if (arg_type == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }
  if (!StructType::IsStruct(arg_type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("struct_values can only be used on a STRUCT, not on ",
              arg_type.ToString()));
  }

  // Since the type of the argument we declared of in `GetFunction` doesn't
  // contain the inner STRUCT type, we should take it from the arguments
  bound_function.GetArguments()[0] = arg_type;

  // Build unnamed TUPLE child list using only the types
  std::vector<LogicalType> unnamed_children;
  auto& children = StructType::GetChildTypes(arguments[0]->GetReturnType());
  unnamed_children.reserve(children.size());
  for (auto& child : children) {
    unnamed_children.emplace_back(child.second);
  }
  bound_function.SetReturnType(LogicalType::TUPLE(std::move(unnamed_children)));
  return nullptr;
}

ScalarFunction StructValuesFun::GetFunction() {
  ScalarFunction func({}, LogicalTypeId::TUPLE, StructValuesFunction,
                      StructValuesBind);
  func.GetSignature().AddParameter("struct", LogicalTypeId::STRUCT);
  return func;
}

}  // namespace duckdb
