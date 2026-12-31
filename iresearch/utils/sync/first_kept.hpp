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
class FirstKept {
 public:
  FirstKept() = default;
  FirstKept(const FirstKept&) = delete;
  FirstKept& operator=(const FirstKept&) = delete;
  ~FirstKept() { Reset(); }

  const T* TryGet() const noexcept {
    return _kept.load(std::memory_order_acquire);
  }

  const T& Keep(T made) const {
    auto own = std::make_unique<const T>(std::move(made));
    const T* first = nullptr;
    return _kept.compare_exchange_strong(first, own.get(),
                                         std::memory_order_acq_rel,
                                         std::memory_order_acquire)
             ? *own.release()
             : *first;
  }

  void Reset() noexcept {
    delete _kept.exchange(nullptr, std::memory_order_acq_rel);
  }

 private:
  mutable std::atomic<const T*> _kept{nullptr};
};

}  // namespace irs
