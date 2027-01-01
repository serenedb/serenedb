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

#include <functional>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/operator/functions.hpp"

namespace duckdb {

template<typename OP>
static ScalarFunctionSet IntegerAndBitFunctions(const Identifier& left,
                                                const Identifier& right,
                                                scalar_function_t bit_function,
                                                const LogicalType& bit_right) {
  ScalarFunctionSet functions;
  for (auto& type : LogicalType::Integral()) {
    ScalarFunction function(
      {}, type,
      irs::Resolve<IntegralTypes>(type.InternalType(), [&]<typename T> {
        return &ScalarFunction::BinaryFunction<T, T, T, OP>;
      }));
    function.GetSignature().AddParameter(left, type).AddParameter(right, type);
    functions.AddFunction(function);
  }
  ScalarFunction function({}, LogicalType::BIT, std::move(bit_function));
  function.GetSignature()
    .AddParameter(left, LogicalType::BIT)
    .AddParameter(right, bit_right);
  functions.AddFunction(function);
  functions.SetFallible();
  return functions;
}

//===--------------------------------------------------------------------===//
// & [bitwise_and], | [bitwise_or], # [bitwise_xor]
//===--------------------------------------------------------------------===//
namespace {

template<typename OP>
struct BitwiseOperator {
  template<typename TA, typename TB, typename TR>
  static TR Operation(TA left, TB right) {
    return static_cast<TR>(OP{}(left, right));
  }
};

template<typename OP, irs::utils::detail::FixedString VERB>
void BitStringFunction(DataChunk& args, ExpressionState&, Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t rhs, string_t lhs) {
      string_t target = heap.EmptyString(rhs.GetSize());
      Bit::Bitwise<OP, VERB>(rhs, lhs, target);
      return target;
    });
}

template<typename OP, irs::utils::detail::FixedString VERB>
ScalarFunctionSet BitwiseFunctions() {
  return IntegerAndBitFunctions<BitwiseOperator<OP>>(
    "left", "right", BitStringFunction<OP, VERB>, LogicalType::BIT);
}

}  // namespace

ScalarFunctionSet BitwiseAndFun::GetFunctions() {
  return BitwiseFunctions<std::bit_and<>, "AND">();
}

ScalarFunctionSet BitwiseOrFun::GetFunctions() {
  return BitwiseFunctions<std::bit_or<>, "OR">();
}

ScalarFunctionSet BitwiseXorFun::GetFunctions() {
  return BitwiseFunctions<std::bit_xor<>, "XOR">();
}

//===--------------------------------------------------------------------===//
// ~ [bitwise_not]
//===--------------------------------------------------------------------===//
namespace {

struct BitwiseNotOperator {
  template<typename TA, typename TR>
  static TR Operation(TA input) {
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
    ScalarFunction fun(
      {}, type,
      irs::Resolve<IntegralTypes>(type.InternalType(), [&]<typename T> {
        return &ScalarFunction::UnaryFunction<T, T, BitwiseNotOperator>;
      }));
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
  return IntegerAndBitFunctions<BitwiseShiftLeftOperator>(
    "input", "shift", BitwiseShiftLeftOperation, LogicalType::INTEGER);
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
  static TR Operation(TA input, TB shift) {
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
  return IntegerAndBitFunctions<BitwiseShiftRightOperator>(
    "input", "shift", BitwiseShiftRightOperation, LogicalType::INTEGER);
}

}  // namespace duckdb
