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

#pragma once

#include <cmath>
#include <cstring>
#include <limits>
#include <vector>

#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

//! Placeholder to insert in Vectors or to use for hashing NULLs
template<typename T>
inline T NullValue() {
  return std::numeric_limits<T>::min();
}

//! This could be two bytes but then GCC gives a warning when it's copied
constexpr const char str_nil[4] = {'\200', '\0', '\0', '\0'};

template<>
inline const char* NullValue() {
  D_ASSERT(str_nil[0] == '\200' && str_nil[1] == '\0' && str_nil[2] == '\0' &&
           str_nil[3] == '\0');
  return str_nil;
}

template<>
inline string_t NullValue() {
  return string_t(NullValue<const char*>());
}

template<>
inline char* NullValue() {
  return (char*)NullValue<const char*>();  // NOLINT
}

template<>
inline std::string NullValue() {
  return std::string(NullValue<const char*>());
}

template<>
inline interval_t NullValue() {
  interval_t null_value;
  null_value.days = NullValue<int32_t>();
  null_value.months = NullValue<int32_t>();
  null_value.micros = NullValue<int64_t>();
  return null_value;
}

template<>
inline hugeint_t NullValue() {
  hugeint_t min;
  min.lower = 0;
  min.upper = std::numeric_limits<int64_t>::min();
  return min;
}

template<>
inline float NullValue() {
  return NAN;
}

template<>
inline double NullValue() {
  return NAN;
}

}  // namespace duckdb
