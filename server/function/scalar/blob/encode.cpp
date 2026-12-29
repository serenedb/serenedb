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

#include <absl/strings/match.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/function/scalar/blob/functions.hpp"

namespace duckdb {
namespace {

void EncodeFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  // encode is essentially a nop cast from varchar to blob
  // we only need to reinterpret the data using the blob type
  result.Reinterpret(args.data[0]);
}

enum class DecodeErrorBehavior : uint8_t {
  STRICT = 1,   // raise an error
  REPLACE = 2,  // replace invalid characters with '?'
  IGNORE = 3,   // ignore invalid characters (remove from string)
};

DecodeErrorBehavior GetDecodeErrorBehavior(const string_t& specifier_p) {
  auto size = specifier_p.GetSize();
  auto data = specifier_p.GetData();
  if (absl::EqualsIgnoreCase(std::string_view(data, size), "strict")) {
    return DecodeErrorBehavior::STRICT;
  } else if (absl::EqualsIgnoreCase(std::string_view(data, size), "replace")) {
    return DecodeErrorBehavior::REPLACE;
  } else if (absl::EqualsIgnoreCase(std::string_view(data, size), "ignore")) {
    return DecodeErrorBehavior::IGNORE;
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG("decode error behavior specifier \"",
                            specifier_p.AsView(), "\" not recognized"));
  }
}

struct UnaryBlobDecodeOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input) {
    auto input_data = input.GetData();
    auto input_length = input.GetSize();
    if (!irs::utf8_utils::IsValid(input_data, input_length)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
        ERR_MSG("Failure in decode: could not convert blob to UTF8 string, the "
                "blob contained invalid UTF8 characters. \nUse "
                "try(decode(BLOB)) to return NULL and continue instead of "
                "returning an error. Specify decode(BLOB, 'replace') to "
                "replace invalid characters with '?'. Specify decode(BLOB, "
                "'ignore') to remove invalid characters when encountered."));
    }
    return input;
  }
};

void UnaryDecodeFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  // decode is also a nop cast, but requires verification if the provided string
  // is actually
  UnaryExecutor::Execute<string_t, string_t, UnaryBlobDecodeOperator>(
    args.data[0], result);
  StringVector::AddHeapReference(result, args.data[0]);
}

void BinaryDecodeFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  // decode is also a nop cast, but requires verification if the provided string
  // is actually
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result,
    [&](const string_t& input, const string_t& error_option) {
      auto input_data = input.GetData();
      auto input_length = input.GetSize();

      if (irs::utf8_utils::IsValid(input_data, input_length)) {
        return input;
      }
      const auto error_behavior = GetDecodeErrorBehavior(error_option);

      switch (error_behavior) {
        case DecodeErrorBehavior::REPLACE:
          return RepairUtf8(Utf8Validation::REPLACE_UTF8, result, input_data,
                            input_length);

        case DecodeErrorBehavior::IGNORE:
          return RepairUtf8(Utf8Validation::IGNORE_UTF8, result, input_data,
                            input_length);

        case DecodeErrorBehavior::STRICT:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
            ERR_MSG(
              "Failure in decode: could not convert blob to UTF8 string, the "
              "blob contained invalid UTF8 characters. \nUse try(decode(BLOB)) "
              "to return NULL and continue instead of returning an error. "
              "Specify decode(BLOB, 'replace') to replace invalid characters "
              "with '?'. Specify decode(BLOB, 'ignore') to remove invalid "
              "characters when encountered."));

        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unimplemented decode error behavior"));
      }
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
