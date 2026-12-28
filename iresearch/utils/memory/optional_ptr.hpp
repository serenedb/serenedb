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

#include <memory>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/system/memory_safety.hpp"

namespace duckdb {

template<typename T, bool SAFE = true>
class optional_ptr {  // NOLINT: mimic std casing
 public:
  optional_ptr() noexcept : ptr(nullptr) {}
  optional_ptr(T* ptr_p)
    : ptr(ptr_p) {  // NOLINT: allow implicit creation from pointer
  }
  optional_ptr(T& ref)
    : ptr(&ref) {  // NOLINT: allow implicit creation from reference
  }
  optional_ptr(const std::unique_ptr<T>& ptr_p)
    : ptr(ptr_p.get()) {  // NOLINT: allow implicit creation from unique pointer
  }
  optional_ptr(const std::shared_ptr<T>& ptr_p)
    : ptr(ptr_p.get()) {  // NOLINT: allow implicit creation from shared pointer
  }

  [[gnu::always_inline]] void CheckValid() const {
    if constexpr (MemorySafety<SAFE>::ENABLED) {
      if (!ptr) [[unlikely]] {
        ThrowOptionalPointerNotSet();
      }
    }
  }

  operator bool() const {  // NOLINT: allow implicit conversion to bool
    return ptr;
  }
  [[gnu::always_inline]] T& operator*() {
    CheckValid();
    return *ptr;
  }
  [[gnu::always_inline]] const T& operator*() const {
    CheckValid();
    return *ptr;
  }
  [[gnu::always_inline]] T* operator->() {
    CheckValid();
    return ptr;
  }
  [[gnu::always_inline]] const T* operator->() const {
    CheckValid();
    return ptr;
  }
  T* get() {  // NOLINT: mimic std casing
    // CheckValid();
    return ptr;
  }
  const T* get() const {  // NOLINT: mimic std casing
    // CheckValid();
    return ptr;
  }
  // this looks dirty - but this is the default behavior of raw pointers
  T* get_mutable() const {  // NOLINT: mimic std casing
    // CheckValid();
    return ptr;
  }

  bool operator==(const optional_ptr& rhs) const = default;

 private:
  T* ptr;
};

template<typename T>
using unsafe_optional_ptr = optional_ptr<T, false>;

}  // namespace duckdb
