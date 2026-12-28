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

#include "iresearch/common/types/uhugeint.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/number_text.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/value.hpp"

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
// Cast/Conversion
//===--------------------------------------------------------------------===//
template<>
bool Uhugeint::TryCast(uhugeint_t input, float& result) {
  double dbl_result;
  Uhugeint::TryCast(input, dbl_result);
  result = (float)dbl_result;
  return true;
}

template<typename REAL_T>
bool CastUhugeintToFloating(uhugeint_t input, REAL_T& result) {
  result = REAL_T(input.lower) +
           REAL_T(input.upper) * REAL_T(std::numeric_limits<uint64_t>::max());
  return true;
}

template<>
bool Uhugeint::TryCast(uhugeint_t input, double& result) {
  return CastUhugeintToFloating<double>(input, result);
}

template<>
bool Uhugeint::TryConvert(const char* value, uhugeint_t& result) {
  auto len = strlen(value);
  string_t string_val(value, UnsafeNumericCast<uint32_t>(len));
  return TryCast::Operation<string_t, uhugeint_t>(string_val, result, true);
}

template<>
bool Uhugeint::TryConvert(float value, uhugeint_t& result) {
  return Uhugeint::TryConvert(double(value), result);
}

template<typename REAL_T>
bool ConvertFloatingToUhugeint(REAL_T value, uhugeint_t& result) {
  if (!Value::IsFinite<REAL_T>(value)) {
    return false;
  }
  if (value < 0 || value >= 340282366920938463463374607431768211456.0) {
    return false;
  }
  result.lower =
    (uint64_t)fmod(value, REAL_T(std::numeric_limits<uint64_t>::max()));
  result.upper =
    (uint64_t)(value / REAL_T(std::numeric_limits<uint64_t>::max()));
  return true;
}

template<>
bool Uhugeint::TryConvert(double value, uhugeint_t& result) {
  return ConvertFloatingToUhugeint<double>(value, result);
}

template<>
bool Uhugeint::TryConvert(long double value, uhugeint_t& result) {
  return ConvertFloatingToUhugeint<long double>(value, result);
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
