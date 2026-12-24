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
#include <memory>
#include <utility>

namespace irs {

template<typename T>
class Derived final {
 public:
  struct Entry {
    const T value;
    const Entry* older = nullptr;
  };

  Derived() = default;
  Derived(const Derived&) noexcept {}
  Derived& operator=(const Derived& other) noexcept {
    if (this != &other) {
      Clear();
    }
    return *this;
  }
  ~Derived() { Clear(); }

  const Entry* Newest() const noexcept {
    return _newest.load(std::memory_order_acquire);
  }
  const T& Add(T value) const {
    auto entry = std::make_unique<Entry>(
      std::move(value), _newest.load(std::memory_order_relaxed));
    while (!_newest.compare_exchange_weak(entry->older, entry.get(),
                                          std::memory_order_release,
                                          std::memory_order_relaxed)) {
    }
    return entry.release()->value;
  }

  bool operator==(const Derived&) const noexcept { return true; }
  template<typename Sink>
  void Serialize(Sink&) const {}
  template<typename Source>
  static Derived Deserialize(Source&) {
    return {};
  }

 private:
  void Clear() noexcept {
    std::unique_ptr<const Entry> entry{
      _newest.exchange(nullptr, std::memory_order_acquire)};
    while (entry) {
      entry.reset(entry->older);
    }
  }

  mutable std::atomic<const Entry*> _newest{nullptr};
};

}  // namespace irs
