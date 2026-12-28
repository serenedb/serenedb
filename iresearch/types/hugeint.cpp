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

#include "iresearch/types/hugeint.hpp"

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// String Conversion
//===--------------------------------------------------------------------===//
std::string Hugeint::ToString(hugeint_t input) {
  char buffer[NumberText::SLACK];
  return std::string(buffer, NumberText::WriteSigned(input, buffer));
}

//===--------------------------------------------------------------------===//
// hugeint_t operators
//===--------------------------------------------------------------------===//
hugeint_t::operator uhugeint_t() const {
  return {static_cast<uint64_t>(this->upper), this->lower};
}

[[noreturn, gnu::noinline]] void Hugeint::ThrowNegateOutOfRange() {
  throw OutOfRangeException("Negation of HUGEINT is out of range!");
}

[[noreturn, gnu::noinline]] void Hugeint::ThrowOutOfRange(const char* format,
                                                          hugeint_t lhs,
                                                          hugeint_t rhs) {
  throw OutOfRangeException(format, lhs.ToString(), rhs.ToString());
}

std::string hugeint_t::ToString() const { return Hugeint::ToString(*this); }

}  // namespace duckdb
