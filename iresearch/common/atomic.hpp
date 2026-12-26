////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/config.h>

#include <algorithm>
#include <atomic>

#include "iresearch/common/typedefs.hpp"

namespace duckdb {

//! Isolate an atomic from neighboring fields on machines with 64- or 128-byte
//! cache lines.
template<typename T>
struct alignas(128) PaddedAtomic : public std::atomic<T> {
  using std::atomic<T>::atomic;
  using std::atomic<T>::operator=;
};

template<typename T>
inline void StoreRacy(T& target, T value) {
#ifdef ABSL_HAVE_THREAD_SANITIZER
  __atomic_store_n(&target, value, __ATOMIC_RELAXED);
#else
  target = value;
#endif
}

template<typename T>
inline T LoadRacy(const T& source) {
#ifdef ABSL_HAVE_THREAD_SANITIZER
  return __atomic_load_n(&source, __ATOMIC_RELAXED);
#else
  return source;
#endif
}

template<typename T>
inline void FillRacy(T* target, idx_t count, T value) {
#ifdef ABSL_HAVE_THREAD_SANITIZER
  for (idx_t i = 0; i < count; i++) {
    __atomic_store_n(target + i, value, __ATOMIC_RELAXED);
  }
#else
  std::fill_n(target, count, value);
#endif
}

//! NOTE: When repeatedly trying to atomically set a value in a loop, you can
//! use as the loop condition:
//! * std::atomic_compare_exchange_weak
//! * std::atomic::compare_exchange_weak
//! If not used as a loop condition, use:
//! * std::atomic_compare_exchange_strong
//! * std::atomic::compare_exchange_strong
//! If this is not done correctly, we may get correctness issues when using
//! older compiler versions (see: issue #14389) Performance may be optimized
//! using std::memory_order, but NOT at the cost of correctness. For correct
//! examples of this, see concurrentqueue.h

}  // namespace duckdb
