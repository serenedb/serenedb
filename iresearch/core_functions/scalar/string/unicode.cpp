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

#include <string.h>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/utils/utf8_utils.hpp"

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
