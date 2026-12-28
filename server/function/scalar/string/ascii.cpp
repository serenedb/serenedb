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

#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

struct AsciiOperator {
  template<typename TA, typename TR>
  static inline TR Operation(const TA& input) {
    auto str = input.GetData();
    int utf8_bytes = 4;
    return irs::utf8_utils::Utf8ToCodepoint(str, utf8_bytes, input.GetSize());
  }
};

ScalarFunction ASCIIFun::GetFunction() {
  ScalarFunction fun(
    {}, LogicalType::INTEGER,
    ScalarFunction::UnaryFunction<string_t, int32_t, AsciiOperator>);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
