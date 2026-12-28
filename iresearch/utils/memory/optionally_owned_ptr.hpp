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
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

template<typename T>
class optionally_owned_ptr {  // NOLINT: mimic std casing
 public:
  optionally_owned_ptr() {}
  optionally_owned_ptr(T* ptr_p)
    : ptr(ptr_p) {  // NOLINT: allow implicit creation from pointer
  }
  optionally_owned_ptr(T& ref)
    : ptr(&ref) {  // NOLINT: allow implicit creation from reference
  }
  optionally_owned_ptr(
    std::unique_ptr<T>&&
      owned_p)  // NOLINT: allow implicit creation from moved unique_ptr
    : owned(std::move(owned_p)), ptr(owned) {}
  optionally_owned_ptr(std::shared_ptr<T> owned_p)  // NOLINT: allow implicit
                                                    // creation from shared_ptr
    : owned_shared(std::move(owned_p)), ptr(*owned_shared) {}
  // Move constructor
  optionally_owned_ptr(optionally_owned_ptr&& other) noexcept
    : owned(std::move(other.owned)),
      owned_shared(std::move(other.owned_shared)),
      ptr(other.ptr) {
    other.ptr = nullptr;
  }
  // Copy constructor
  optionally_owned_ptr(const optionally_owned_ptr& other) = delete;

  operator bool() const {  // NOLINT: allow implicit conversion to bool
    return ptr;
  }
  T& operator*() { return *ptr; }
  const T& operator*() const { return *ptr; }
  T* operator->() { return ptr.get(); }
  const T* operator->() const { return ptr.get(); }
  T* get() {  // NOLINT: mimic std casing
    return ptr.get();
  }
  const T* get() const {  // NOLINT: mimic std casing
    return ptr.get();
  }
  bool is_owned() const {  // NOLINT: mimic std casing
    return owned != nullptr || owned_shared != nullptr;
  }
  const std::unique_ptr<T>& get_owned_unique() const { return owned; }
  const std::shared_ptr<T>& get_owned_shared() const { return owned_shared; }
  // this looks dirty - but this is the default behavior of raw pointers
  T* get_mutable() const {  // NOLINT: mimic std casing
    return ptr.get_mutable();
  }

  optionally_owned_ptr<T>& operator=(T& ref) {
    owned = nullptr;
    owned_shared = nullptr;
    ptr = optional_ptr<T>(ref);
    return *this;
  }
  optionally_owned_ptr<T>& operator=(T* ref) {
    owned = nullptr;
    owned_shared = nullptr;
    ptr = optional_ptr<T>(ref);
    return *this;
  }

  bool operator==(const optionally_owned_ptr& rhs) const = default;

 private:
  std::unique_ptr<T> owned;
  std::shared_ptr<T> owned_shared;
  optional_ptr<T> ptr;
};

}  // namespace duckdb
