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

#include <absl/base/optimization.h>

#include <atomic>
#include <cstdint>
#include <deque>
#include <utility>

namespace irs {

template<typename T>
class ABSL_CACHELINE_ALIGNED Published {
 public:
  class Reader;

  const T* Newest() const { return _newest.load(std::memory_order_acquire); }

  void Add(T value) {
    _newest.store(&_values.emplace_back(std::move(value)),
                  std::memory_order_release);
    _version.fetch_add(1, std::memory_order_release);
  }

  void Reset() {
    _newest.store(nullptr, std::memory_order_release);
    _version.fetch_add(1, std::memory_order_release);
    _values.clear();
  }

 private:
  std::atomic<uint64_t> _version{0};
  std::atomic<const T*> _newest{nullptr};
  std::deque<T> _values;
};

template<typename T>
class Published<T>::Reader {
 public:
  bool IsNewest(const Published& published) const {
    return published._version.load(std::memory_order_acquire) == _version;
  }

  bool Refresh(const Published& published) {
    const auto version = published._version.load(std::memory_order_acquire);
    if (version == _version) {
      return false;
    }
    _version = version;
    _value = published.Newest();
    return true;
  }

  explicit operator bool() const { return _value != nullptr; }
  const T& operator*() const { return *_value; }
  const T* operator->() const { return _value; }

 private:
  uint64_t _version = 0;
  const T* _value = nullptr;
};

}  // namespace irs
