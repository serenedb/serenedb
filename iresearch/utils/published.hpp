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
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <optional>
#include <utility>

namespace irs {

template<typename T>
class ABSL_CACHELINE_ALIGNED Published {
 public:
  class Reader;

  bool HasValue() const {
    return IsOfValue(_version.load(std::memory_order_acquire));
  }

  std::optional<T> Newest() const {
    const absl::ReaderMutexLock lock{_mutex};
    return HasValue() ? std::optional<T>{_value} : std::nullopt;
  }

  void Set(T value) {
    const absl::MutexLock lock{_mutex};
    _value = std::move(value);
    _version.store((_version.load(std::memory_order_relaxed) + 1) | 1,
                   std::memory_order_release);
  }

  void Reset() {
    const absl::MutexLock lock{_mutex};
    _version.store((_version.load(std::memory_order_relaxed) | 1) + 1,
                   std::memory_order_release);
  }

 private:
  static bool IsOfValue(uint64_t version) { return version % 2 != 0; }

  std::atomic<uint64_t> _version{0};
  mutable absl::Mutex _mutex;
  T _value ABSL_GUARDED_BY(_mutex);
};

template<typename T>
class Published<T>::Reader {
 public:
  bool IsNewest(const Published& published) const {
    return published._version.load(std::memory_order_acquire) == _version;
  }

  bool Refresh(const Published& published) {
    if (IsNewest(published)) {
      return false;
    }
    const absl::ReaderMutexLock lock{published._mutex};
    _version = published._version.load(std::memory_order_relaxed);
    if (*this) {
      _value = published._value;
    }
    return true;
  }

  explicit operator bool() const { return IsOfValue(_version); }
  const T& operator*() const { return _value; }
  const T* operator->() const { return &_value; }

 private:
  uint64_t _version = 0;
  T _value;
};

}  // namespace irs
