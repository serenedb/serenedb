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

#include <string.h>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

struct UnicodeOperator {
  template<typename TA, typename TR>
  static inline TR Operation(const TA& input) {
    uint32_t codepoint;
    const auto len = input.GetSize();
    if (len == 0 || irs::utf8_utils::DecodeWellFormed(input.GetData(), len,
                                                      codepoint) == 0) {
      return -1;
    }
    return static_cast<TR>(codepoint);
  }
};

ScalarFunction UnicodeFun::GetFunction() {
  ScalarFunction fun(
    {}, LogicalType::INTEGER,
    ScalarFunction::UnaryFunction<string_t, int32_t, UnicodeOperator>);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
