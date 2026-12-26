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

#include "iresearch/core_functions/scalar/enum_functions.hpp"

#include <algorithm>

#include "iresearch/common/vector/list_vector.hpp"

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

template<typename FUN>
static void VisitPositions(const Vector& values, FUN&& fun) {
  const auto visit = [&]<typename T>(T) {
    idx_t row = 0;
    for (const auto entry : values.Values<T>()) {
      if (entry.IsValid()) {
        fun(row, idx_t(entry.GetValue()));
      }
      row++;
    }
  };
  if (values.GetType().id() != LogicalTypeId::ENUM) {
    return;
  }
  switch (EnumType::GetPhysicalType(values.GetType())) {
    case PhysicalType::UINT8:
      return visit(uint8_t());
    case PhysicalType::UINT16:
      return visit(uint16_t());
    default:
      return visit(uint32_t());
  }
}

static void EnumRangeBoundaryFunction(DataChunk& input, ExpressionState& state,
                                      Vector& result) {
  D_ASSERT(input.ColumnCount() == 2);
  const auto& first = input.data[0];
  const auto& last = input.data[1];
  // the binder guarantees that at least one of the parameters is an ENUM
  const auto& enum_type = first.GetType().id() == LogicalTypeId::ENUM
                            ? first.GetType()
                            : last.GetType();
  const auto size = EnumType::GetSize(enum_type);

  ListVector::GetChildMutable(result).Reference(
    EnumType::GetValuesInsertOrder(enum_type));
  ListVector::SetListSize(result, size);
  FlatVector::SetSize(result, input.size());
  auto ranges = FlatVector::GetDataMutable<list_entry_t>(result);
  std::fill_n(ranges, input.size(), list_entry_t{0, size});
  VisitPositions(first, [&](idx_t row, idx_t position) {
    ranges[row] = {position, size - position};
  });
  VisitPositions(last, [&](idx_t row, idx_t position) {
    auto& range = ranges[row];
    range.length = position < range.offset ? 0 : position + 1 - range.offset;
  });
}

static void EnumCodeFunction(DataChunk& input, ExpressionState& state,
                             Vector& result) {
  D_ASSERT(input.GetTypes().size() == 1);
  result.Reinterpret(input.data[0]);
}

static void CheckEnumParameter(const Expression& expr) {
  if (expr.HasParameter()) {
    throw ParameterNotResolvedException();
  }
}

static std::unique_ptr<FunctionData> BindEnumFunction(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  CheckEnumParameter(*arguments[0]);
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::ENUM) {
    throw BinderException("This function needs an ENUM as an argument");
  }
  return nullptr;
}

static std::unique_ptr<FunctionData> BindEnumCodeFunction(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  CheckEnumParameter(*arguments[0]);
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::ENUM) {
    throw BinderException("This function needs an ENUM as an argument");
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
      throw InternalException("Unsupported Enum Internal Type");
  }

  return nullptr;
}

static std::unique_ptr<FunctionData> BindEnumRangeBoundaryFunction(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  CheckEnumParameter(*arguments[0]);
  CheckEnumParameter(*arguments[1]);
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::ENUM &&
      arguments[0]->GetReturnType() != LogicalType::SQLNULL) {
    throw BinderException("This function needs an ENUM as an argument");
  }
  if (arguments[1]->GetReturnType().id() != LogicalTypeId::ENUM &&
      arguments[1]->GetReturnType() != LogicalType::SQLNULL) {
    throw BinderException("This function needs an ENUM as an argument");
  }
  if (arguments[0]->GetReturnType() == LogicalType::SQLNULL &&
      arguments[1]->GetReturnType() == LogicalType::SQLNULL) {
    throw BinderException("This function needs an ENUM as an argument");
  }
  if (arguments[0]->GetReturnType().id() == LogicalTypeId::ENUM &&
      arguments[1]->GetReturnType().id() == LogicalTypeId::ENUM &&
      arguments[0]->GetReturnType() != arguments[1]->GetReturnType()) {
    throw BinderException(
      "The parameters need to link to ONLY one enum OR be NULL ");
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
