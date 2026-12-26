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

#pragma once

#include <string.h>

#include <algorithm>
#include <functional>
#include <type_traits>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/tree_delete.hpp"

#if defined(_WIN32) || defined(_WIN64)
#define DUCKDB_WINDOWS
#endif
// On macOS, sys/cdefs.h doesn't contain c++:
// #if __STDC_VERSION__ < 199901
// #define __restrict
// #else
// #define __restrict      restrict
// #endif
#ifdef __APPLE__
#undef __restrict
#define __restrict __restrict__
#endif

namespace duckdb {

//! Align value (ceiling) (not for pointer types)
template<typename T, T val = 8,
         typename = typename std::enable_if<!std::is_pointer<T>::value>::type>
static inline T AlignValue(T n) {
  return ((n + (val - 1)) / val) * val;
}

template<typename T>
static T AlignValue(T n, T val) {
  return ((n + (val - 1)) / val) * val;
}

template<typename T, T val = 8>
constexpr inline T AlignValueFloor(T n) {
  return (n / val) * val;
}

template<typename T>
const T Load(const_data_ptr_t ptr) {
  T ret;
  memcpy(&ret, ptr, sizeof(ret));  // NOLINT
  return ret;
}

template<typename T>
void Store(const T& val, data_ptr_t ptr) {
  memcpy(ptr, (void*)&val, sizeof(val));  // NOLINT
}

//! Returns whether or not two reference wrappers refer to the same object
template<typename T, typename U>
bool RefersToSameObject(const std::reference_wrapper<T>& a,
                        const std::reference_wrapper<U>& b) {
  return RefersToSameObject(a.get(), b.get());
}

template<typename T, typename U>
bool RefersToSameObject(const T& a, const U& b) {
  static_assert(
    std::is_same_v<T, U> || std::is_base_of_v<T, U> || std::is_base_of_v<U, T>,
    "RefersToSameObject requires T and U to be related by inheritance");
  return static_cast<const void*>(&a) == static_cast<const void*>(&b);
}

template<typename T, typename SRC>
void DynamicCastCheck(const SRC* source) {
#ifndef __APPLE__
  // Actual check is on the fact that dynamic_cast and reinterpret_cast are
  // equivalent
  D_ASSERT(reinterpret_cast<const T*>(source) ==
           dynamic_cast<const T*>(source));
#endif
}

}  // namespace duckdb
