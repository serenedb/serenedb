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

#include <string>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// String Conversion
//===--------------------------------------------------------------------===//
const hugeint_t Hugeint::POWERS_OF_TEN[]{
  hugeint_t(1),
  hugeint_t(10),
  hugeint_t(100),
  hugeint_t(1000),
  hugeint_t(10000),
  hugeint_t(100000),
  hugeint_t(1000000),
  hugeint_t(10000000),
  hugeint_t(100000000),
  hugeint_t(1000000000),
  hugeint_t(10000000000),
  hugeint_t(100000000000),
  hugeint_t(1000000000000),
  hugeint_t(10000000000000),
  hugeint_t(100000000000000),
  hugeint_t(1000000000000000),
  hugeint_t(10000000000000000),
  hugeint_t(100000000000000000),
  hugeint_t(1000000000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(10),
  hugeint_t(1000000000000000000) * hugeint_t(100),
  hugeint_t(1000000000000000000) * hugeint_t(1000),
  hugeint_t(1000000000000000000) * hugeint_t(10000),
  hugeint_t(1000000000000000000) * hugeint_t(100000),
  hugeint_t(1000000000000000000) * hugeint_t(1000000),
  hugeint_t(1000000000000000000) * hugeint_t(10000000),
  hugeint_t(1000000000000000000) * hugeint_t(100000000),
  hugeint_t(1000000000000000000) * hugeint_t(1000000000),
  hugeint_t(1000000000000000000) * hugeint_t(10000000000),
  hugeint_t(1000000000000000000) * hugeint_t(100000000000),
  hugeint_t(1000000000000000000) * hugeint_t(1000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(10000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(100000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(1000000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(10000000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(100000000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(1000000000000000000),
  hugeint_t(1000000000000000000) * hugeint_t(1000000000000000000) *
    hugeint_t(10),
  hugeint_t(1000000000000000000) * hugeint_t(1000000000000000000) *
    hugeint_t(100)};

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
