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

#include "iresearch/common/types/hugeint.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/hugeint.hpp"
#include "iresearch/common/number_text.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/types/uhugeint.hpp"
#include "iresearch/common/types/value.hpp"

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
// Hugeint Cast/Conversion
//===--------------------------------------------------------------------===//
template<>
bool Hugeint::TryCast(hugeint_t input, float& result) {
  double dbl_result;
  Hugeint::TryCast(input, dbl_result);
  result = (float)dbl_result;
  return true;
}

template<typename REAL_T>
bool CastBigintToFloating(hugeint_t input, REAL_T& result) {
  switch (input.upper) {
    case -1:
      // special case for upper = -1 to avoid rounding issues in small negative
      // numbers
      result = -REAL_T(std::numeric_limits<uint64_t>::max() - input.lower) - 1;
      break;
    default:
      result = REAL_T(input.lower) +
               REAL_T(input.upper) *
                 (REAL_T(std::numeric_limits<uint64_t>::max()) + 1);
      break;
  }
  return true;
}

template<>
bool Hugeint::TryCast(hugeint_t input, double& result) {
  return CastBigintToFloating<double>(input, result);
}

template<>
bool Hugeint::TryCast(hugeint_t input, long double& result) {
  return CastBigintToFloating<long double>(input, result);
}

template<>
bool Hugeint::TryConvert(const char* value, hugeint_t& result) {
  auto len = strlen(value);
  string_t string_val(value, UnsafeNumericCast<uint32_t>(len));
  return TryCast::Operation<string_t, hugeint_t>(string_val, result, true);
}

template<>
bool Hugeint::TryConvert(float value, hugeint_t& result) {
  return Hugeint::TryConvert(double(value), result);
}

template<typename REAL_T>
bool ConvertFloatingToBigint(REAL_T value, hugeint_t& result) {
  if (!Value::IsFinite<REAL_T>(value)) {
    return false;
  }
  if (value <= -170141183460469231731687303715884105728.0 ||
      value >= 170141183460469231731687303715884105727.0) {
    return false;
  }
  bool negative = value < 0;
  if (negative) {
    value = -value;
  }
  result.lower =
    (uint64_t)fmod(value, REAL_T(std::numeric_limits<uint64_t>::max()));
  result.upper =
    (int64_t)(value / REAL_T(std::numeric_limits<uint64_t>::max()));
  if (negative) {
    Hugeint::NegateInPlace(result);
  }
  return true;
}

template<>
bool Hugeint::TryConvert(double value, hugeint_t& result) {
  return ConvertFloatingToBigint<double>(value, result);
}

template<>
bool Hugeint::TryConvert(long double value, hugeint_t& result) {
  return ConvertFloatingToBigint<long double>(value, result);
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
