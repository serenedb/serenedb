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

#include <algorithm>
#include <array>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/function/scalar/enum/functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

template<bool LAST>
static void EnumBoundFunction(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  const auto& type = input.data[0].GetType();
  const auto size = EnumType::GetSize(type);
  const auto& labels = EnumType::GetValuesInsertOrder(type);
  result.Reference(size == 0 ? Value(LogicalType::VARCHAR)
                             : labels.GetValue(LAST ? size - 1 : 0),
                   count_t(input.size()));
}

static void EnumRangeFunction(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  const auto& type = input.data[0].GetType();
  const auto size = EnumType::GetSize(type);
  ListVector::GetChildMutable(result).Reference(
    EnumType::GetValuesInsertOrder(type));
  ListVector::SetListSize(result, size);
  FlatVector::SetSize(result, input.size());
  result.SetVectorType(VectorType::CONSTANT_VECTOR);
  ConstantVector::GetData<list_entry_t>(result)[0] = {0, size};
}

static void ReadPositions(const Vector& values, uint32_t if_null, idx_t count,
                          uint32_t* positions) {
  const auto read = [&]<typename T> {
    UnifiedVectorFormat format;
    values.ToUnifiedFormat(format);
    const auto* data = UnifiedVectorFormat::GetData<T>(format);
    if (!format.sel->IsSet() && format.validity.CannotHaveNull()) {
      std::copy_n(data, count, positions);
      return;
    }
    const auto position_of = [&](idx_t row) -> uint32_t {
      const auto at = format.sel->get_index(row);
      return format.validity.RowIsValid(at) ? data[at] : if_null;
    };
    if (values.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      std::fill_n(positions, count, position_of(0));
      return;
    }
    for (idx_t row = 0; row < count; row++) {
      positions[row] = position_of(row);
    }
  };
  if (values.GetType().id() != LogicalTypeId::ENUM) {
    std::fill_n(positions, count, if_null);
    return;
  }
  irs::Resolve<EnumTypes>(EnumType::GetPhysicalType(values.GetType()), read);
}

static void EnumRangeBoundaryFunction(DataChunk& input, ExpressionState& state,
                                      Vector& result) {
  D_ASSERT(input.ColumnCount() == 2);
  const auto& left = input.data[0];
  const auto& right = input.data[1];
  // the binder guarantees that at least one of the parameters is an ENUM
  const auto& enum_type = left.GetType().id() == LogicalTypeId::ENUM
                            ? left.GetType()
                            : right.GetType();
  const auto size = EnumType::GetSize(enum_type);
  const auto count = input.size();

  std::array<uint32_t, STANDARD_VECTOR_SIZE> first;
  std::array<uint32_t, STANDARD_VECTOR_SIZE> last;
  ReadPositions(left, 0, count, first.data());
  ReadPositions(right, static_cast<uint32_t>(size) - 1, count, last.data());

  ListVector::GetChildMutable(result).Reference(
    EnumType::GetValuesInsertOrder(enum_type));
  ListVector::SetListSize(result, size);
  FlatVector::SetSize(result, count);
  auto ranges = FlatVector::GetDataMutable<list_entry_t>(result);
  for (idx_t row = 0; row < count; row++) {
    ranges[row] = {first[row],
                   last[row] < first[row] ? 0 : last[row] - first[row] + 1};
  }
}

static void EnumCodeFunction(DataChunk& input, ExpressionState& state,
                             Vector& result) {
  D_ASSERT(input.GetTypes().size() == 1);
  result.Reinterpret(input.data[0]);
}

[[noreturn]] static void ThrowNeedsEnum(BindScalarFunctionInput& input,
                                        const Expression& argument) {
  const auto& type = argument.GetReturnType();
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
    ERR_MSG(input.GetBoundFunction().GetName(), "() needs an enum, not ",
            type.id() == LogicalTypeId::SQLNULL ? "NULL" : type.ToString()),
    CURSOR_POS(argument));
}

static std::unique_ptr<FunctionData> BindEnumFunction(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  arguments[0]->RequireParameterValues();
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::ENUM) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("This function needs an ENUM as an argument"));
  }
  return nullptr;
}

static std::unique_ptr<FunctionData> BindEnumCodeFunction(
  BindScalarFunctionInput& input) {
  BindEnumFunction(input);
  input.GetBoundFunction().SetReturnType(irs::Resolve<EnumTypes>(
    EnumType::GetPhysicalType(input.GetArguments()[0]->GetReturnType()),
    []<typename T> { return PrimitiveToLogicalType<T>(); }));
  return nullptr;
}

static std::unique_ptr<FunctionData> BindEnumRangeBoundaryFunction(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  arguments[0]->RequireParameterValues();
  arguments[1]->RequireParameterValues();
  for (const idx_t i : {0, 1}) {
    const auto type = arguments[1 - i]->GetReturnType();
    if (type.id() == LogicalTypeId::ENUM &&
        ExpressionBinder::GetExpressionReturnType(*arguments[i]).id() ==
          LogicalTypeId::STRING_LITERAL) {
      arguments[i] = BoundCastExpression::AddCastToType(
        input.GetClientContext(), std::move(arguments[i]), type);
    }
  }
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::ENUM &&
      arguments[0]->GetReturnType() != LogicalType::SQLNULL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("This function needs an ENUM as an argument"));
  }
  if (arguments[1]->GetReturnType().id() != LogicalTypeId::ENUM &&
      arguments[1]->GetReturnType() != LogicalType::SQLNULL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("This function needs an ENUM as an argument"));
  }
  if (arguments[0]->GetReturnType() == LogicalType::SQLNULL &&
      arguments[1]->GetReturnType() == LogicalType::SQLNULL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("This function needs an ENUM as an argument"));
  }
  if (arguments[0]->GetReturnType().id() == LogicalTypeId::ENUM &&
      arguments[1]->GetReturnType().id() == LogicalTypeId::ENUM &&
      arguments[0]->GetReturnType() != arguments[1]->GetReturnType()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("The parameters need to link to ONLY one enum OR be NULL "));
  }
  return nullptr;
}

ScalarFunction EnumFirstFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::VARCHAR, EnumBoundFunction<false>,
                            BindEnumFunction);
  fun.GetSignature().AddParameter("enum", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

ScalarFunction EnumLastFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::VARCHAR, EnumBoundFunction<true>,
                            BindEnumFunction);
  fun.GetSignature().AddParameter("enum", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

ScalarFunction EnumCodeFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::ANY, EnumCodeFunction,
                            BindEnumCodeFunction);
  fun.GetSignature().AddParameter("enum", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

ScalarFunctionSet EnumRangeFun::GetFunctions() {
  auto fun = ScalarFunction({}, LogicalType::LIST(LogicalType::VARCHAR),
                            EnumRangeFunction, BindEnumFunction);
  fun.GetSignature().AddParameter("enum", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);

  ScalarFunctionSet set("enum_range");
  set.AddFunction(std::move(fun));
  set.AddFunction(EnumRangeBoundaryFun::GetFunction());
  return set;
}

ScalarFunction EnumRangeBoundaryFun::GetFunction() {
  auto fun =
    ScalarFunction({}, LogicalType::LIST(LogicalType::VARCHAR),
                   EnumRangeBoundaryFunction, BindEnumRangeBoundaryFunction);
  fun.GetSignature()
    .AddParameter("start", LogicalType::ANY)
    .AddParameter("end", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
