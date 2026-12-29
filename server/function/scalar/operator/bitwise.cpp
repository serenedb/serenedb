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

#include "iresearch/types/bit.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/operator/functions.hpp"

namespace duckdb {

template<typename OP>
static scalar_function_t GetScalarIntegerUnaryFunction(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      return &ScalarFunction::UnaryFunction<int8_t, int8_t, OP>;
    case LogicalTypeId::SMALLINT:
      return &ScalarFunction::UnaryFunction<int16_t, int16_t, OP>;
    case LogicalTypeId::INTEGER:
      return &ScalarFunction::UnaryFunction<int32_t, int32_t, OP>;
    case LogicalTypeId::BIGINT:
      return &ScalarFunction::UnaryFunction<int64_t, int64_t, OP>;
    case LogicalTypeId::UTINYINT:
      return &ScalarFunction::UnaryFunction<uint8_t, uint8_t, OP>;
    case LogicalTypeId::USMALLINT:
      return &ScalarFunction::UnaryFunction<uint16_t, uint16_t, OP>;
    case LogicalTypeId::UINTEGER:
      return &ScalarFunction::UnaryFunction<uint32_t, uint32_t, OP>;
    case LogicalTypeId::UBIGINT:
      return &ScalarFunction::UnaryFunction<uint64_t, uint64_t, OP>;
    case LogicalTypeId::HUGEINT:
      return &ScalarFunction::UnaryFunction<hugeint_t, hugeint_t, OP>;
    case LogicalTypeId::UHUGEINT:
      return &ScalarFunction::UnaryFunction<uhugeint_t, uhugeint_t, OP>;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unimplemented type for GetScalarIntegerUnaryFunction"));
  }
}

template<typename OP>
static scalar_function_t GetScalarIntegerBinaryFunction(
  const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
      return &ScalarFunction::BinaryFunction<int8_t, int8_t, int8_t, OP>;
    case LogicalTypeId::SMALLINT:
      return &ScalarFunction::BinaryFunction<int16_t, int16_t, int16_t, OP>;
    case LogicalTypeId::INTEGER:
      return &ScalarFunction::BinaryFunction<int32_t, int32_t, int32_t, OP>;
    case LogicalTypeId::BIGINT:
      return &ScalarFunction::BinaryFunction<int64_t, int64_t, int64_t, OP>;
    case LogicalTypeId::UTINYINT:
      return &ScalarFunction::BinaryFunction<uint8_t, uint8_t, uint8_t, OP>;
    case LogicalTypeId::USMALLINT:
      return &ScalarFunction::BinaryFunction<uint16_t, uint16_t, uint16_t, OP>;
    case LogicalTypeId::UINTEGER:
      return &ScalarFunction::BinaryFunction<uint32_t, uint32_t, uint32_t, OP>;
    case LogicalTypeId::UBIGINT:
      return &ScalarFunction::BinaryFunction<uint64_t, uint64_t, uint64_t, OP>;
    case LogicalTypeId::HUGEINT:
      return &ScalarFunction::BinaryFunction<hugeint_t, hugeint_t, hugeint_t,
                                             OP>;
    case LogicalTypeId::UHUGEINT:
      return &ScalarFunction::BinaryFunction<uhugeint_t, uhugeint_t, uhugeint_t,
                                             OP>;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unimplemented type for GetScalarIntegerBinaryFunction"));
  }
}

//===--------------------------------------------------------------------===//
// & [bitwise_and]
//===--------------------------------------------------------------------===//
namespace {

struct BitwiseANDOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left & right;
  }
};

void BitwiseANDOperation(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t rhs, string_t lhs) {
      string_t target = heap.EmptyString(rhs.GetSize());

      Bit::BitwiseAnd(rhs, lhs, target);
      return target;
    });
}

}  // namespace

ScalarFunctionSet BitwiseAndFun::GetFunctions() {
  ScalarFunctionSet functions;
  for (auto& type : LogicalType::Integral()) {
    ScalarFunction fun(
      {}, type, GetScalarIntegerBinaryFunction<BitwiseANDOperator>(type));
    fun.GetSignature().AddParameter("left", type).AddParameter("right", type);
    functions.AddFunction(fun);
  }
  ScalarFunction bit_fun({}, LogicalType::BIT, BitwiseANDOperation);
  bit_fun.GetSignature()
    .AddParameter("left", LogicalType::BIT)
    .AddParameter("right", LogicalType::BIT);
  functions.AddFunction(bit_fun);
  functions.SetFallible();
  return functions;
}

//===--------------------------------------------------------------------===//
// | [bitwise_or]
//===--------------------------------------------------------------------===//
namespace {

struct BitwiseOROperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left | right;
  }
};

void BitwiseOROperation(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t rhs, string_t lhs) {
      string_t target = heap.EmptyString(rhs.GetSize());

      Bit::BitwiseOr(rhs, lhs, target);
      return target;
    });
}

}  // namespace

ScalarFunctionSet BitwiseOrFun::GetFunctions() {
  ScalarFunctionSet functions;
  for (auto& type : LogicalType::Integral()) {
    ScalarFunction fun({}, type,
                       GetScalarIntegerBinaryFunction<BitwiseOROperator>(type));
    fun.GetSignature().AddParameter("left", type).AddParameter("right", type);
    functions.AddFunction(fun);
  }
  ScalarFunction bit_fun({}, LogicalType::BIT, BitwiseOROperation);
  bit_fun.GetSignature()
    .AddParameter("left", LogicalType::BIT)
    .AddParameter("right", LogicalType::BIT);
  functions.AddFunction(bit_fun);
  functions.SetFallible();
  return functions;
}

//===--------------------------------------------------------------------===//
// # [bitwise_xor]
//===--------------------------------------------------------------------===//
namespace {

struct BitwiseXOROperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    return left ^ right;
  }
};

void BitwiseXOROperation(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t rhs, string_t lhs) {
      string_t target = heap.EmptyString(rhs.GetSize());

      Bit::BitwiseXor(rhs, lhs, target);
      return target;
    });
}

}  // namespace

ScalarFunctionSet BitwiseXorFun::GetFunctions() {
  ScalarFunctionSet functions;
  for (auto& type : LogicalType::Integral()) {
    ScalarFunction fun(
      {}, type, GetScalarIntegerBinaryFunction<BitwiseXOROperator>(type));
    fun.GetSignature().AddParameter("left", type).AddParameter("right", type);
    functions.AddFunction(fun);
  }
  ScalarFunction bit_fun({}, LogicalType::BIT, BitwiseXOROperation);
  bit_fun.GetSignature()
    .AddParameter("left", LogicalType::BIT)
    .AddParameter("right", LogicalType::BIT);
  functions.AddFunction(bit_fun);
  functions.SetFallible();
  return functions;
}

//===--------------------------------------------------------------------===//
// ~ [bitwise_not]
//===--------------------------------------------------------------------===//
namespace {

struct BitwiseNotOperator {
  template<typename TA, typename TR>
  static inline TR Operation(TA input) {
    return ~input;
  }
};

void BitwiseNOTOperation(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](string_t input) {
      string_t target = heap.EmptyString(input.GetSize());

      Bit::BitwiseNot(input, target);
      return target;
    });
}

}  // namespace

ScalarFunctionSet BitwiseNotFun::GetFunctions() {
  ScalarFunctionSet functions;
  for (auto& type : LogicalType::Integral()) {
    ScalarFunction fun({}, type,
                       GetScalarIntegerUnaryFunction<BitwiseNotOperator>(type));
    fun.GetSignature().AddParameter("input", type);
    functions.AddFunction(fun);
  }
  ScalarFunction bit_fun({}, LogicalType::BIT, BitwiseNOTOperation);
  bit_fun.GetSignature().AddParameter("input", LogicalType::BIT);
  functions.AddFunction(bit_fun);
  functions.SetFallible();
  return functions;
}

//===--------------------------------------------------------------------===//
// << [bitwise_left_shift]
//===--------------------------------------------------------------------===//
namespace {

struct BitwiseShiftLeftOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA input, TB shift) {
    TA max_shift = MaxShift<TA>();
    if (input < 0 || shift < 0) {
      ThrowOutOfRange(input, shift);
    }
    if (shift >= max_shift) {
      if (input == 0) {
        return 0;
      }
      ThrowOutOfRange(input, shift);
    }
    if (shift == 0) {
      return input;
    }
    if (input == 0) {
      return 0;
    }
    TA max_value = UnsafeNumericCast<TA>((TA(1) << (max_shift - shift - 1)));
    if (input >= max_value) {
      ThrowOutOfRange(input, shift);
    }
    return UnsafeNumericCast<TR>(input << shift);
  }

  template<typename TA>
  static TA MaxShift() {
    return TA(sizeof(TA) * 8) + (NumericLimits<TA>::IsSigned() ? 0 : 1);
  }

  template<typename TA, typename TB>
  [[noreturn, gnu::noinline]] static void ThrowOutOfRange(TA input, TB shift) {
    if (input < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Cannot left-shift negative number ",
                              NumericHelper::ToString(input)));
    }
    if (shift < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("Cannot left-shift by negative number ",
                              NumericHelper::ToString(shift)));
    }
    if (shift >= MaxShift<TA>()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
        ERR_MSG("Left-shift value ", NumericHelper::ToString(shift),
                " is out of range"));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("Overflow in left shift (", NumericHelper::ToString(input),
              " << ", NumericHelper::ToString(shift), ")"));
  }
};

void BitwiseShiftLeftOperation(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  BinaryExecutor::Execute<string_t, int32_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t input, int32_t shift) {
      auto max_shift = UnsafeNumericCast<int32_t>(Bit::BitLength(input));
      if (shift == 0) {
        return input;
      }
      if (shift < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("Cannot left-shift by negative number ",
                                NumericHelper::ToString(shift)));
      }
      string_t target = StringVector::EmptyString(result, input.GetSize());

      if (shift >= max_shift) {
        Bit::SetEmptyBitString(target, input);
        return target;
      }
      Bit::LeftShift(input, UnsafeNumericCast<idx_t>(shift), target);
      return target;
    });
}

}  // namespace

ScalarFunctionSet LeftShiftFun::GetFunctions() {
  ScalarFunctionSet functions;
  for (auto& type : LogicalType::Integral()) {
    ScalarFunction fun(
      {}, type, GetScalarIntegerBinaryFunction<BitwiseShiftLeftOperator>(type));
    fun.GetSignature().AddParameter("input", type).AddParameter("shift", type);
    functions.AddFunction(fun);
  }
  ScalarFunction bit_fun({}, LogicalType::BIT, BitwiseShiftLeftOperation);
  bit_fun.GetSignature()
    .AddParameter("input", LogicalType::BIT)
    .AddParameter("shift", LogicalType::INTEGER);
  functions.AddFunction(bit_fun);
  functions.SetFallible();
  return functions;
}

//===--------------------------------------------------------------------===//
// >> [bitwise_right_shift]
//===--------------------------------------------------------------------===//
namespace {

template<typename T>
bool RightShiftInRange(T shift) {
  return shift >= 0 && shift < T(sizeof(T) * 8);
}

struct BitwiseShiftRightOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA input, TB shift) {
    return RightShiftInRange(shift) ? input >> shift : 0;
  }
};

void BitwiseShiftRightOperation(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  BinaryExecutor::Execute<string_t, int32_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t input, int32_t shift) {
      auto max_shift = UnsafeNumericCast<int32_t>(Bit::BitLength(input));
      if (shift == 0) {
        return input;
      }
      string_t target = StringVector::EmptyString(result, input.GetSize());
      if (shift < 0 || shift >= max_shift) {
        Bit::SetEmptyBitString(target, input);
        return target;
      }
      Bit::RightShift(input, UnsafeNumericCast<idx_t>(shift), target);
      return target;
    });
}

}  // namespace

ScalarFunctionSet RightShiftFun::GetFunctions() {
  ScalarFunctionSet functions;
  for (auto& type : LogicalType::Integral()) {
    ScalarFunction fun(
      {}, type,
      GetScalarIntegerBinaryFunction<BitwiseShiftRightOperator>(type));
    fun.GetSignature().AddParameter("input", type).AddParameter("shift", type);
    functions.AddFunction(fun);
  }
  ScalarFunction bit_fun({}, LogicalType::BIT, BitwiseShiftRightOperation);
  bit_fun.GetSignature()
    .AddParameter("input", LogicalType::BIT)
    .AddParameter("shift", LogicalType::INTEGER);
  functions.AddFunction(bit_fun);
  functions.SetFallible();
  return functions;
}

}  // namespace duckdb
