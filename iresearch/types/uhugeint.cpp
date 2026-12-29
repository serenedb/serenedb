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

#include <string>

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// String Conversion
//===--------------------------------------------------------------------===//
const uhugeint_t Uhugeint::POWERS_OF_TEN[]{
  uhugeint_t(1),
  uhugeint_t(10),
  uhugeint_t(100),
  uhugeint_t(1000),
  uhugeint_t(10000),
  uhugeint_t(100000),
  uhugeint_t(1000000),
  uhugeint_t(10000000),
  uhugeint_t(100000000),
  uhugeint_t(1000000000),
  uhugeint_t(10000000000),
  uhugeint_t(100000000000),
  uhugeint_t(1000000000000),
  uhugeint_t(10000000000000),
  uhugeint_t(100000000000000),
  uhugeint_t(1000000000000000),
  uhugeint_t(10000000000000000),
  uhugeint_t(100000000000000000),
  uhugeint_t(1000000000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(10),
  uhugeint_t(1000000000000000000) * uhugeint_t(100),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000),
  uhugeint_t(1000000000000000000) * uhugeint_t(10000),
  uhugeint_t(1000000000000000000) * uhugeint_t(100000),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(10000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(100000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(10000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(100000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(10000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(100000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(10000000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(100000000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000000000000000000),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000000000000000000) *
    uhugeint_t(10),
  uhugeint_t(1000000000000000000) * uhugeint_t(1000000000000000000) *
    uhugeint_t(100)};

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
