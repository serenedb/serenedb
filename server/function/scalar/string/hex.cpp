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

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>

#include "iresearch/types/blob.hpp"
#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/digits.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct HexStrOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    auto data = input.GetData();
    auto size = input.GetSize();

    // Allocate empty space
    auto target = heap.EmptyString(size * 2);
    auto output = target.GetDataWriteable();

    absl::BytesToHexStringInternal<true>(
      reinterpret_cast<const unsigned char*>(data), output, size);

    target.Finalize();
    return target;
  }
};

struct BinaryStrOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    auto data = input.GetData();
    auto size = input.GetSize();

    // Allocate empty space
    auto target = heap.EmptyString(size * 8);
    auto output = target.GetDataWriteable();

    for (idx_t i = 0; i < size; ++i) {
      absl::big_endian::Store64(
        output + 8 * i, irs::EightDigits<1>(static_cast<uint8_t>(data[i])));
    }

    target.Finalize();
    return target;
  }
};

template<int DIGIT_BITS>
struct FromDigitsOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    const auto digits = input.AsView();
    auto target = heap.EmptyString((digits.size() * DIGIT_BITS + 7) / 8);
    auto* const output = data_ptr_cast(target.GetDataWriteable());
    const auto valid = DIGIT_BITS == 4 ? irs::HexToBytes(digits, output)
                                       : irs::BitsToBytes(digits, output);
    if (valid != digits.size()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("Invalid input for ", DIGIT_BITS == 4 ? "hex" : "binary",
                " digit: ", digits.substr(valid, 1)));
    }
    target.Finalize();
    return target;
  }
};

template<typename OP>
static void StringFunction(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t, OP>(args.data[0], result);
}

static void AddHexParam(ScalarFunction& fun, const LogicalType& type,
                        const Identifier& name) {
  fun.GetSignature().AddParameter(name, type);
}

ScalarFunctionSet HexFun::GetFunctions() {
  ScalarFunctionSet to_hex;

  ScalarFunction string_fun({}, LogicalType::VARCHAR,
                            StringFunction<HexStrOperator>);
  AddHexParam(string_fun, LogicalType::VARCHAR, "string");
  to_hex.AddFunction(string_fun);

  ScalarFunction bignum_fun({}, LogicalType::VARCHAR,
                            StringFunction<HexStrOperator>);
  AddHexParam(bignum_fun, LogicalType::BIGNUM, "value");
  to_hex.AddFunction(bignum_fun);

  ScalarFunction blob_fun({}, LogicalType::VARCHAR,
                          StringFunction<HexStrOperator>);
  AddHexParam(blob_fun, LogicalType::BLOB, "blob");
  to_hex.AddFunction(blob_fun);

  ScalarFunction bigint_fun({}, LogicalType::VARCHAR,
                            DigitsFunction<int64_t, 4, true>);
  AddHexParam(bigint_fun, LogicalType::BIGINT, "value");
  to_hex.AddFunction(bigint_fun);

  ScalarFunction ubigint_fun({}, LogicalType::VARCHAR,
                             DigitsFunction<uint64_t, 4, true>);
  AddHexParam(ubigint_fun, LogicalType::UBIGINT, "value");
  to_hex.AddFunction(ubigint_fun);

  ScalarFunction hugeint_fun({}, LogicalType::VARCHAR,
                             DigitsFunction<hugeint_t, 4, true>);
  AddHexParam(hugeint_fun, LogicalType::HUGEINT, "value");
  to_hex.AddFunction(hugeint_fun);

  ScalarFunction uhugeint_fun({}, LogicalType::VARCHAR,
                              DigitsFunction<uhugeint_t, 4, true>);
  AddHexParam(uhugeint_fun, LogicalType::UHUGEINT, "value");
  to_hex.AddFunction(uhugeint_fun);

  return to_hex;
}

ScalarFunction UnhexFun::GetFunction() {
  ScalarFunction function({}, LogicalType::BLOB,
                          StringFunction<FromDigitsOperator<4>>);
  function.GetSignature().AddParameter("value", LogicalType::VARCHAR);
  function.SetFallible();
  return function;
}

ScalarFunctionSet BinFun::GetFunctions() {
  ScalarFunctionSet to_binary;

  ScalarFunction string_fun({}, LogicalType::VARCHAR,
                            StringFunction<BinaryStrOperator>);
  AddHexParam(string_fun, LogicalType::VARCHAR, "string");
  to_binary.AddFunction(string_fun);

  ScalarFunction bignum_fun({}, LogicalType::VARCHAR,
                            StringFunction<BinaryStrOperator>);
  AddHexParam(bignum_fun, LogicalType::BIGNUM, "value");
  to_binary.AddFunction(bignum_fun);

  ScalarFunction ubigint_fun({}, LogicalType::VARCHAR,
                             DigitsFunction<uint64_t, 1>);
  AddHexParam(ubigint_fun, LogicalType::UBIGINT, "value");
  to_binary.AddFunction(ubigint_fun);

  ScalarFunction bigint_fun({}, LogicalType::VARCHAR,
                            DigitsFunction<int64_t, 1>);
  AddHexParam(bigint_fun, LogicalType::BIGINT, "value");
  to_binary.AddFunction(bigint_fun);

  ScalarFunction hugeint_fun({}, LogicalType::VARCHAR,
                             DigitsFunction<hugeint_t, 1>);
  AddHexParam(hugeint_fun, LogicalType::HUGEINT, "value");
  to_binary.AddFunction(hugeint_fun);

  ScalarFunction uhugeint_fun({}, LogicalType::VARCHAR,
                              DigitsFunction<uhugeint_t, 1>);
  AddHexParam(uhugeint_fun, LogicalType::UHUGEINT, "value");
  to_binary.AddFunction(uhugeint_fun);

  return to_binary;
}

ScalarFunction UnbinFun::GetFunction() {
  ScalarFunction function({}, LogicalType::BLOB,
                          StringFunction<FromDigitsOperator<1>>);
  function.GetSignature().AddParameter("value", LogicalType::VARCHAR);
  function.SetFallible();
  return function;
}

}  // namespace duckdb
