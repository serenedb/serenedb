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

#include <memory>
#include <new>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sync/blocking_once.hpp"

namespace irs {

template<typename T>
class Lazy {
 public:
  Lazy() noexcept {}
  ~Lazy() {
    if (_once.Done()) {
      std::destroy_at(&_value);
    }
  }

  bool Done() const noexcept { return _once.Done(); }

  const T* TryGet() const noexcept { return Done() ? &_value : nullptr; }

  template<typename Make>
  const T& Get(Make&& make) const {
    _once.Call([&] {
      ::new (static_cast<void*>(std::addressof(_value)))
        T(std::forward<Make>(make)());
    });
    return _value;
  }

 private:
  mutable BlockingOnce _once;
  union {
    mutable T _value;
  };
};

namespace detail {

template<typename P>
class LazyPointer {
 public:
  bool Done() const noexcept { return _once.Done(); }

  P::element_type* TryGet() const noexcept {
    return Done() ? _value.get() : nullptr;
  }

  const P& Value() const noexcept {
    SDB_ASSERT(Done());
    return _value;
  }

  template<typename Make>
  const P& Get(Make&& make) const {
    _once.Call([&] { _value = std::forward<Make>(make)(); });
    return _value;
  }

  void Reset() noexcept {
    _value = nullptr;
    _once.Reset();
  }

 private:
  mutable BlockingOnce _once;
  mutable P _value;
};

}  // namespace detail

template<typename T>
class Lazy<std::shared_ptr<T>>
  : public detail::LazyPointer<std::shared_ptr<T>> {};

template<typename T, typename D>
class Lazy<std::unique_ptr<T, D>>
  : public detail::LazyPointer<std::unique_ptr<T, D>> {};

}  // namespace irs
