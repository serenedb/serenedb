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
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct StructKeysBindData : public FunctionData {
  const LogicalType type;
  Vector keys_vector;

  explicit StructKeysBindData(const LogicalType& type_p)
    : type(type_p), keys_vector(LogicalType::LIST(LogicalType::VARCHAR), 2) {
    const auto& child_types = StructType::GetChildTypes(type);
    const auto count = child_types.size();

    auto list_writer =
      FlatVector::Writer<VectorListType<string_t>>(keys_vector, 2);
    idx_t idx = 0;
    for (auto& child_writer : list_writer.WriteList(count)) {
      child_writer.WriteValue(
        string_t(child_types[idx++].first.GetIdentifierName()));
    }
    list_writer.WriteNull();
  }

  bool Equals(const FunctionData& other) const override {
    auto& o = downCast<StructKeysBindData>(other);
    // Compare type and flag (content is derived from them)
    return type == o.type;
  }

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<StructKeysBindData>(type);
  }
};

static void StructKeysFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  const auto& input = args.data[0];
  const idx_t count = args.size();

  auto& data = downCast<StructKeysBindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  auto& keys_vector = data.keys_vector;

  // If the input is a constant, we must return a CONSTANT_VECTOR
  if (args.AllConstant()) {
    ConstantVector::Reference(result, count_t(count), keys_vector, 0, 1);
    return;
  }

  // Non-constant input: return a DICTIONARY_VECTOR over two entries (keys list
  // and NULL) to preserve per-row NULLs Build the dictionary selection: 0 for
  // non-null input, 1 for null input
  SelectionVector sel(count);
  auto validity_entries = input.Validity();
  for (idx_t i = 0; i < count; i++) {
    sel.set_index(i, !validity_entries.IsValid(i));
  }

  result.Slice(keys_vector, sel, count);
}

static std::unique_ptr<FunctionData> StructKeysBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  const auto& return_type = arguments[0]->GetReturnType();
  if (return_type.id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("struct_keys() expects a STRUCT argument"));
  }
  return std::make_unique<StructKeysBindData>(arguments[0]->GetReturnType());
}

ScalarFunction StructKeysFun::GetFunction() {
  ScalarFunction func({}, LogicalType::LIST(LogicalType::VARCHAR),
                      StructKeysFunction, StructKeysBind);
  func.GetSignature().AddParameter("struct", LogicalTypeId::ANY);
  return func;
}

}  // namespace duckdb
