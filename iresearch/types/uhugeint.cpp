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

#include "iresearch/types/uhugeint.hpp"

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// String Conversion
//===--------------------------------------------------------------------===//
std::string Uhugeint::ToString(uhugeint_t input) {
  char buffer[NumberText::SLACK];
  return std::string(buffer, NumberText::WriteUnsigned(input, buffer));
}

//===--------------------------------------------------------------------===//
// uhugeint_t operators
//===--------------------------------------------------------------------===//
uhugeint_t::operator hugeint_t() const {
  return {static_cast<int64_t>(this->upper), this->lower};
}

[[noreturn, gnu::noinline]] void Uhugeint::ThrowOutOfRange(const char* format,
                                                           uhugeint_t lhs,
                                                           uhugeint_t rhs) {
  throw OutOfRangeException(format, lhs.ToString(), rhs.ToString());
}

std::string uhugeint_t::ToString() const { return Uhugeint::ToString(*this); }

}  // namespace duckdb
