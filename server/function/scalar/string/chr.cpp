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
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

struct ChrOperator {
  static void GetCodepoint(int32_t input, char c[], int& utf8_bytes) {
    if (input < 0 ||
        !irs::utf8_utils::CodepointToUtf8(input, utf8_bytes, &c[0])) {
      THROW_SQL_ERROR(ERR_CODE(input < 0 ? ERRCODE_INVALID_PARAMETER_VALUE
                                         : ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("Invalid UTF8 Codepoint ", input));
    }
  }

  template<typename TA, typename TR>
  static inline TR Operation(const TA& input) {
    char c[5] = {'\0', '\0', '\0', '\0', '\0'};
    int utf8_bytes;
    GetCodepoint(input, c, utf8_bytes);
    return string_t(&c[0], UnsafeNumericCast<uint32_t>(utf8_bytes));
  }
};

ScalarFunction ChrFun::GetFunction() {
  ScalarFunction function(
    "chr", {}, LogicalType::VARCHAR,
    ScalarFunction::UnaryFunction<int32_t, string_t, ChrOperator>);
  function.GetSignature().AddParameter("code_point", LogicalType::INTEGER);
  // throws if the codepoint is not a valid UTF8 codepoint
  function.SetFallible();
  return function;
}

}  // namespace duckdb
