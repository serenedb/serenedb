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

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "server/function/scalar/blob/functions.hpp"

namespace duckdb {
namespace {

void EncodeFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  // encode is essentially a nop cast from varchar to blob
  // we only need to reinterpret the data using the blob type
  result.Reinterpret(args.data[0]);
}

[[noreturn]] IRS_NO_INLINE void ThrowInvalidUtf8() {
  throw ConversionException(
    "Failure in decode: could not convert blob to UTF8 string, the blob "
    "contained invalid UTF8 characters. \n"
    "Use try(decode(BLOB)) to return NULL and continue instead of "
    "returning an error. "
    "Specify decode(BLOB, 'replace') to replace invalid characters with "
    "'?'. "
    "Specify decode(BLOB, 'ignore') to remove invalid characters when "
    "encountered.");
}

Utf8Validation ParseMode(std::string_view text) {
  if (const auto mode = TryEnumFromString<Utf8Validation>(text)) {
    return *mode;
  }
  throw ConversionException(
    "decode error behavior specifier \"%s\" not recognized", text);
}

void UnaryDecodeFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [](string_t input) {
      if (!irs::utf8_utils::IsValid(input.GetData(), input.GetSize())) {
        ThrowInvalidUtf8();
      }
      return input;
    });
  StringVector::AddHeapReference(result, args.data[0]);
}

void BinaryDecodeFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result, [&](string_t input, string_t mode) {
      if (irs::utf8_utils::IsValid(input.GetData(), input.GetSize())) {
        return input;
      }
      const auto repair = ParseMode(mode.AsView());
      if (repair == Utf8Validation::STRICT_UTF8) {
        ThrowInvalidUtf8();
      }
      return RepairUtf8(repair, result, input.GetData(), input.GetSize());
    });
  StringVector::AddHeapReference(result, args.data[0]);
}

}  // namespace

ScalarFunction EncodeFun::GetFunction() {
  ScalarFunction func({}, LogicalType::BLOB, EncodeFunction);
  func.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return func;
}

ScalarFunctionSet DecodeFun::GetFunctions() {
  ScalarFunctionSet decode("decode");

  ScalarFunction unary_function({}, LogicalType::VARCHAR, UnaryDecodeFunction);
  unary_function.GetSignature().AddParameter("blob", LogicalType::BLOB);

  ScalarFunction binary_function({}, LogicalType::VARCHAR,
                                 BinaryDecodeFunction);
  binary_function.GetSignature()
    .AddParameter("blob", LogicalType::BLOB)
    .AddParameter("error_option", LogicalType::VARCHAR);

  decode.AddFunction(unary_function);
  decode.AddFunction(binary_function);
  decode.SetFallible();

  return decode;
}

}  // namespace duckdb
