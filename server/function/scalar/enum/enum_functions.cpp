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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/function/scalar/enum/functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {

static void EnumFirstFunction(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  auto types = input.GetTypes();
  D_ASSERT(types.size() == 1);
  auto enum_size = EnumType::GetSize(types[0]);
  auto& enum_vector = EnumType::GetValuesInsertOrder(types[0]);
  auto val =
    enum_size == 0 ? Value(LogicalType::VARCHAR) : enum_vector.GetValue(0);
  result.Reference(val, count_t(input.size()));
}

static void EnumLastFunction(DataChunk& input, ExpressionState& state,
                             Vector& result) {
  auto types = input.GetTypes();
  D_ASSERT(types.size() == 1);
  auto enum_size = EnumType::GetSize(types[0]);
  auto& enum_vector = EnumType::GetValuesInsertOrder(types[0]);
  auto val = enum_size == 0 ? Value(LogicalType::VARCHAR)
                            : enum_vector.GetValue(enum_size - 1);
  result.Reference(val, count_t(input.size()));
}

static void EnumRangeFunction(DataChunk& input, ExpressionState& state,
                              Vector& result) {
  auto types = input.GetTypes();
  D_ASSERT(types.size() == 1);
  auto enum_size = EnumType::GetSize(types[0]);
  auto& enum_vector = EnumType::GetValuesInsertOrder(types[0]);
  std::vector<Value> enum_values;
  for (idx_t i = 0; i < enum_size; i++) {
    enum_values.emplace_back(enum_vector.GetValue(i));
  }
  auto val = Value::LIST(LogicalType::VARCHAR, enum_values);
  result.Reference(val, count_t(input.size()));
}

static void ReadPositions(const Vector& values, uint32_t if_null, idx_t count,
                          uint32_t* positions) {
  const auto read = [&]<typename T>(T) {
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
  switch (EnumType::GetPhysicalType(values.GetType())) {
    case PhysicalType::UINT8:
      return read(uint8_t());
    case PhysicalType::UINT16:
      return read(uint16_t());
    default:
      return read(uint32_t());
  }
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

static void CheckEnumParameter(const Expression& expr) {
  if (expr.HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
}

static std::unique_ptr<FunctionData> BindEnumFunction(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  CheckEnumParameter(*arguments[0]);
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::ENUM) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("This function needs an ENUM as an argument"));
  }
  return nullptr;
}

static std::unique_ptr<FunctionData> BindEnumCodeFunction(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  CheckEnumParameter(*arguments[0]);
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::ENUM) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("This function needs an ENUM as an argument"));
  }

  auto phy_type = EnumType::GetPhysicalType(arguments[0]->GetReturnType());
  switch (phy_type) {
    case PhysicalType::UINT8:
      bound_function.SetReturnType(LogicalType(LogicalTypeId::UTINYINT));
      break;
    case PhysicalType::UINT16:
      bound_function.SetReturnType(LogicalType(LogicalTypeId::USMALLINT));
      break;
    case PhysicalType::UINT32:
      bound_function.SetReturnType(LogicalType(LogicalTypeId::UINTEGER));
      break;
    case PhysicalType::UINT64:
      bound_function.SetReturnType(LogicalType(LogicalTypeId::UBIGINT));
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported Enum Internal Type"));
  }

  return nullptr;
}

static std::unique_ptr<FunctionData> BindEnumRangeBoundaryFunction(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  CheckEnumParameter(*arguments[0]);
  CheckEnumParameter(*arguments[1]);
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
  auto fun = ScalarFunction({}, LogicalType::VARCHAR, EnumFirstFunction,
                            BindEnumFunction);
  fun.GetSignature().AddParameter("enum", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

ScalarFunction EnumLastFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::VARCHAR, EnumLastFunction,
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
