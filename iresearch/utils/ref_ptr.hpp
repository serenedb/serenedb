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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

#include "iresearch/utils/assert.hpp"

namespace irs {

class RefCounted {
 public:
  RefCounted() = default;
  RefCounted(const RefCounted&) noexcept {}
  RefCounted& operator=(const RefCounted&) noexcept { return *this; }

  void AddRef() const noexcept {
    [[maybe_unused]] const auto refs =
      _refs.fetch_add(1, std::memory_order_relaxed);
    SDB_ASSERT(refs != 0);
  }

  [[nodiscard]] bool Release() const noexcept {
    return Unique() || _refs.fetch_sub(1, std::memory_order_acq_rel) == 1;
  }

  bool Unique() const noexcept {
    return _refs.load(std::memory_order_acquire) == 1;
  }

 protected:
  ~RefCounted() = default;

 private:
  mutable std::atomic<uint32_t> _refs{1};
};

template<typename T>
class [[clang::trivial_abi]] RefPtr {
 public:
  RefPtr() = default;
  RefPtr(std::nullptr_t) noexcept {}
  explicit RefPtr(T* ptr) noexcept : _ptr{ptr} {
    if (_ptr) {
      _ptr->AddRef();
    }
  }
  RefPtr(const RefPtr& other) noexcept : RefPtr{other._ptr} {}
  RefPtr(RefPtr&& other) noexcept : _ptr{std::exchange(other._ptr, nullptr)} {}
  template<typename U>
    requires std::is_convertible_v<U*, T*>
  RefPtr(const RefPtr<U>& other) noexcept
    : RefPtr{static_cast<T*>(other._ptr)} {}
  template<typename U>
    requires std::is_convertible_v<U*, T*>
  RefPtr(RefPtr<U>&& other) noexcept
    : _ptr{std::exchange(other._ptr, nullptr)} {}
  ~RefPtr() {
    if (_ptr && _ptr->Release()) {
      delete _ptr;
    }
  }

  RefPtr& operator=(const RefPtr& other) noexcept {
    if (_ptr != other._ptr) {
      RefPtr{other}.swap(*this);
    }
    return *this;
  }
  RefPtr& operator=(RefPtr&& other) noexcept {
    RefPtr{std::move(other)}.swap(*this);
    return *this;
  }

  void swap(RefPtr& other) noexcept { std::swap(_ptr, other._ptr); }
  void reset() noexcept { RefPtr{}.swap(*this); }

  T* get() const noexcept { return _ptr; }
  T& operator*() const noexcept {
    SDB_ASSERT(_ptr);
    return *_ptr;
  }
  T* operator->() const noexcept {
    SDB_ASSERT(_ptr);
    return _ptr;
  }
  explicit operator bool() const noexcept { return _ptr != nullptr; }
  bool operator==(const RefPtr& other) const noexcept = default;

 private:
  template<typename U>
  friend class RefPtr;
  template<typename U, typename... Args>
  friend RefPtr<U> MakeRef(Args&&... args);

  T* _ptr = nullptr;
};

template<typename T, typename... Args>
RefPtr<T> MakeRef(Args&&... args) {
  RefPtr<T> result;
  result._ptr = new T(std::forward<Args>(args)...);
  return result;
}

}  // namespace irs
