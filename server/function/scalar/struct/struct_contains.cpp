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
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/list/list_elements.hpp"
#include "server/function/scalar/struct/functions.hpp"

namespace duckdb {

template<typename RETURN_TYPE, bool FIND_NULLS = false>
static void StructSearchFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  constexpr bool RETURNS_POSITION = std::is_same_v<RETURN_TYPE, int32_t>;
  const auto count = args.size();
  if (result.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(count));
    return;
  }
  const auto& structs = args.data[0];
  const auto& entries = StructVector::GetEntries(structs);
  const auto& targets = args.data[1];
  VisitElementType(targets.GetType(), [&]<typename T> {
    struct Member {
      int32_t position;
      ComparedValues<T> values;
    };
    const ComparedValues<T> wanted{targets, count};
    std::vector<Member> members;
    for (idx_t i = 0; i < entries.size(); ++i) {
      if (wanted.AreKeys() || entries[i].GetType().InternalType() ==
                                targets.GetType().InternalType()) {
        members.push_back({UnsafeNumericCast<int32_t>(i + 1),
                           ComparedValues<T>{entries[i], count}});
      }
    }
    if (RETURNS_POSITION && members.empty()) {
      ConstantVector::SetNull(result, count_t(count));
      return;
    }
    UnifiedVectorFormat format;
    structs.ToUnifiedFormat(format);
    auto rows = FlatVector::Writer<RETURN_TYPE>(result, count);
    for (idx_t row = 0; row < count; ++row) {
      const auto target = wanted.IndexOf(row);
      const bool is_null = !wanted.IsValid(target);
      if (!format.validity.RowIsValid(format.sel->get_index(row)) ||
          (is_null && !FIND_NULLS)) {
        rows.WriteNull();
        continue;
      }
      int32_t found = 0;
      for (const auto& [position, values] : members) {
        const auto index = values.IndexOf(row);
        const bool matches =
          values.IsValid(index)
            ? !is_null &&
                Equals::Operation(values.Data()[index], wanted.Data()[target])
            : is_null;
        if (matches) {
          found = position;
        }
      }
      if (RETURNS_POSITION && found == 0) {
        rows.WriteNull();
      } else {
        rows.WriteValue(static_cast<RETURN_TYPE>(found));
      }
    }
  });
}

static std::unique_ptr<FunctionData> StructContainsBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2);
  auto& child_type = arguments[0]->GetReturnType();
  if (child_type.id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }

  if (child_type.id() == LogicalTypeId::SQLNULL) {
    bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
    bound_function.GetArguments()[1] = LogicalTypeId::UNKNOWN;
    bound_function.SetReturnType(LogicalType::SQLNULL);
    return nullptr;
  }

  auto& struct_children =
    StructType::GetChildTypes(arguments[0]->GetReturnType());
  if (struct_children.empty()) {
    // an empty struct contains nothing, the search always returns false (or
    // position 0)
    bound_function.GetArguments()[0] = child_type;
    return nullptr;
  }
  if (child_type.id() != LogicalTypeId::TUPLE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(SQLQuotedIdentifier::ToString(bound_function.GetName()),
              " can only be used on unnamed structs"));
  }
  bound_function.GetArguments()[0] = child_type;

  // the value type must match one of the struct's children
  LogicalType max_child_type = arguments[1]->GetReturnType();
  std::vector<bool> compatible_children;
  for (auto& child : struct_children) {
    compatible_children.push_back(LogicalType::TryGetMaxLogicalType(
      context, child.second, max_child_type, max_child_type));
  }

  // cast all compatible children to the final max type
  child_list_t<LogicalType> cast_children;
  for (idx_t i = 0; i < struct_children.size(); i++) {
    auto& child = struct_children[i];
    cast_children.emplace_back(
      child.first, compatible_children[i] ? max_child_type : child.second);
    if (compatible_children[i]) {
      bound_function.GetArguments()[1] = max_child_type;
    }
  }

  // the input is an unnamed struct - represent it as a TUPLE
  bound_function.GetArguments()[0] = LogicalType::TUPLE(cast_children);

  return nullptr;
}

ScalarFunction StructContainsFun::GetFunction() {
  ScalarFunction fun("struct_contains", {}, LogicalType::BOOLEAN,
                     StructSearchFunction<bool>, StructContainsBind);
  fun.GetSignature()
    .AddParameter("struct", LogicalTypeId::TUPLE)
    .AddParameter("entry", LogicalType::ANY);
  return fun;
}

ScalarFunction StructPositionFun::GetFunction() {
  ScalarFunction fun("struct_contains", {}, LogicalType::INTEGER,
                     StructSearchFunction<int32_t, true>, StructContainsBind);
  fun.GetSignature()
    .AddParameter("struct", LogicalTypeId::TUPLE)
    .AddParameter("entry", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
