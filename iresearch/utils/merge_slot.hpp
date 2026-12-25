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
#include <memory>
#include <tuple>
#include <utility>

#include "iresearch/utils/noncopyable.hpp"

namespace irs {

template<typename T>
class MergeSlot : private util::Noncopyable {
 public:
  ~MergeSlot() { TakePart(); }

  explicit operator bool() const noexcept {
    return _merged.load(std::memory_order_acquire);
  }

  T& operator*() const noexcept {
    return *_merged.load(std::memory_order_acquire)->value;
  }

  T* operator->() const noexcept { return &**this; }

  std::unique_ptr<T> Take() noexcept {
    const auto part = TakePart();
    return part ? std::move(part->value) : nullptr;
  }

  void Add(std::unique_ptr<T> value, size_t weight = 1) {
    auto part = std::make_unique<Part>(std::move(value), weight);
    while (!Put(part)) {
      if (auto other = TakePart()) {
        if (other->weight >= part->weight) {
          std::swap(part, other);
        }
        part->value->Combine(*other->value);
        part->weight += other->weight;
      }
    }
  }

 private:
  struct ABSL_CACHELINE_ALIGNED Part {
    std::unique_ptr<T> value;
    size_t weight;
  };

  bool Put(std::unique_ptr<Part>& part) noexcept {
    Part* empty = nullptr;
    if (!_merged.compare_exchange_strong(empty, part.get(),
                                         std::memory_order_release,
                                         std::memory_order_relaxed)) {
      return false;
    }
    std::ignore = part.release();
    return true;
  }

  std::unique_ptr<Part> TakePart() noexcept {
    return std::unique_ptr<Part>{
      _merged.exchange(nullptr, std::memory_order_acquire)};
  }

  std::atomic<Part*> _merged{nullptr};
};

}  // namespace irs
