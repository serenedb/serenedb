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
#include "server/function/scalar/bit/functions.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// BitStringFunction
//===--------------------------------------------------------------------===//
template<bool FROM_STRING>
static void BitStringFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  BinaryExecutor::Execute<string_t, int32_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t input, int32_t n) {
      if (n < 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("The bitstring length cannot be negative"));
      }
      idx_t input_length;
      if constexpr (FROM_STRING) {
        input_length = input.GetSize();
      } else {
        input_length = Bit::BitLength(input);
      }
      if (idx_t(n) < input_length) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Length must be equal or larger than input string"));
      }

      idx_t len = Bit::ComputeBitstringLen(UnsafeNumericCast<idx_t>(n));
      string_t target = StringVector::EmptyString(result, len);
      if constexpr (FROM_STRING) {
        Bit::BitString(input, UnsafeNumericCast<idx_t>(n), target);
      } else {
        Bit::ExtendBitString(input, UnsafeNumericCast<idx_t>(n), target);
      }
      target.Finalize();
      return target;
    });
}

ScalarFunctionSet BitStringFun::GetFunctions() {
  ScalarFunctionSet set("bitstring");

  ScalarFunction fun_varchar({}, LogicalType::BIT, BitStringFunction<true>);
  fun_varchar.GetSignature()
    .AddParameter("bitstring", LogicalType::VARCHAR)
    .AddParameter("length", LogicalType::INTEGER);
  set.AddFunction(std::move(fun_varchar));

  ScalarFunction fun_bit({}, LogicalType::BIT, BitStringFunction<false>);
  fun_bit.GetSignature()
    .AddParameter("bitstring", LogicalType::BIT)
    .AddParameter("length", LogicalType::INTEGER);
  set.AddFunction(std::move(fun_bit));

  set.SetFallible();
  return set;
}

namespace {

string_t CreateBitStringSortKey(string_t input, Vector& result) {
  const auto bit_length = Bit::BitLength(input);
  auto target = StringVector::EmptyString(result, bit_length);
  auto data = data_ptr_cast(target.GetDataWriteable());
  for (idx_t bit_idx = 0; bit_idx < bit_length; bit_idx++) {
    data[bit_idx] = Bit::SortKeyByte(input, bit_idx);
  }
  target.Finalize();
  return target;
}

}  // namespace

static void BitStringSortKeyFunction(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result,
    [&](string_t input) { return CreateBitStringSortKey(input, result); });
}

ScalarFunction BitStringSortKeyFun::GetFunction() {
  ScalarFunction func({}, LogicalType::BLOB, BitStringSortKeyFunction);
  func.GetSignature().AddParameter("bitstring", LogicalType::BIT);
  return func;
}

//===--------------------------------------------------------------------===//
// get_bit
//===--------------------------------------------------------------------===//
namespace {

struct GetBitOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA input, TB n) {
    if (n < 0 || (idx_t)n >= Bit::BitLength(input)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
        ERR_MSG("bit index ", n, " out of valid range (0..",
                static_cast<int64_t>(Bit::BitLength(input)) - 1, ")"));
    }
    return UnsafeNumericCast<TR>(
      Bit::GetBit(input, UnsafeNumericCast<idx_t>(n)));
  }
};

}  // namespace
ScalarFunction GetBitFun::GetFunction() {
  ScalarFunction func(
    {}, LogicalType::INTEGER,
    ScalarFunction::BinaryFunction<string_t, int32_t, int32_t, GetBitOperator>);
  func.GetSignature()
    .AddParameter("bitstring", LogicalType::BIT)
    .AddParameter("index", LogicalType::INTEGER);
  func.SetFallible();
  return func;
}

//===--------------------------------------------------------------------===//
// set_bit
//===--------------------------------------------------------------------===//
static void SetBitOperation(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  TernaryExecutor::Execute<string_t, int32_t, int32_t, string_t>(
    args.data[0], args.data[1], args.data[2], result,
    [&](string_t input, int32_t n, int32_t new_value) {
      if (new_value != 0 && new_value != 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("The new bit must be 1 or 0"));
      }
      if (n < 0 || (idx_t)n >= Bit::BitLength(input)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
          ERR_MSG("bit index ", n, " out of valid range (0..",
                  static_cast<int64_t>(Bit::BitLength(input)) - 1, ")"));
      }
      string_t target = StringVector::EmptyString(result, input.GetSize());
      memcpy(target.GetDataWriteable(), input.GetData(), input.GetSize());
      Bit::SetBit(target, UnsafeNumericCast<idx_t>(n),
                  UnsafeNumericCast<idx_t>(new_value));
      return target;
    });
}

ScalarFunction SetBitFun::GetFunction() {
  ScalarFunction function({}, LogicalType::BIT, SetBitOperation);
  function.GetSignature()
    .AddParameter("bitstring", LogicalType::BIT)
    .AddParameter("index", LogicalType::INTEGER)
    .AddParameter("new_value", LogicalType::INTEGER);
  function.SetFallible();
  return function;
}

//===--------------------------------------------------------------------===//
// bit_position
//===--------------------------------------------------------------------===//
namespace {

struct BitPositionOperator {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA substring, TB input) {
    if (substring.GetSize() > input.GetSize()) {
      return 0;
    }
    return UnsafeNumericCast<TR>(Bit::BitPosition(substring, input));
  }
};

}  // namespace

ScalarFunction BitPositionFun::GetFunction() {
  ScalarFunction func(
    {}, LogicalType::INTEGER,
    ScalarFunction::BinaryFunction<string_t, string_t, int32_t,
                                   BitPositionOperator>);
  func.GetSignature()
    .AddParameter("substring", LogicalType::BIT)
    .AddParameter("bitstring", LogicalType::BIT);
  return func;
}

}  // namespace duckdb
