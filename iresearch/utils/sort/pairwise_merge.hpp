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
#include <memory>
#include <tuple>
#include <utility>

namespace irs {

template<typename Run>
class PairwiseMerge {
 public:
  PairwiseMerge() = default;
  PairwiseMerge(const PairwiseMerge&) = delete;
  PairwiseMerge& operator=(const PairwiseMerge&) = delete;
  ~PairwiseMerge() { TakeWaiting(); }

  template<typename Merge>
  void Add(Run run, const Merge& merge) {
    LeaveMerged(std::make_unique<Run>(std::move(run)), merge);
  }

  template<typename Change, typename Merge>
  void Update(const Change& change, const Merge& merge) {
    auto own = TakeWaiting();
    if (!own) {
      own = std::make_unique<Run>();
    }
    change(*own);
    LeaveMerged(std::move(own), merge);
  }

  Run Take() {
    const auto last = TakeWaiting();
    return last ? std::move(*last) : Run{};
  }

 private:
  template<typename Merge>
  void LeaveMerged(std::unique_ptr<Run> own, const Merge& merge) {
    while (!TryLeave(own)) {
      if (const auto other = TakeWaiting()) {
        merge(*own, *other);
      }
    }
  }

  bool TryLeave(std::unique_ptr<Run>& run) {
    Run* nobody = nullptr;
    if (!_waiting.compare_exchange_strong(nobody, run.get(),
                                          std::memory_order_release,
                                          std::memory_order_relaxed)) {
      return false;
    }
    std::ignore = run.release();
    return true;
  }

  std::unique_ptr<Run> TakeWaiting() {
    return std::unique_ptr<Run>{
      _waiting.exchange(nullptr, std::memory_order_acquire)};
  }

  std::atomic<Run*> _waiting{nullptr};
};

template<typename T>
class OrderedMerge {
 public:
  void Add(std::unique_ptr<T> value) {
    const auto number = _parts.fetch_add(1, std::memory_order_relaxed);
    _merge.Add({std::move(value), number}, [](Part& own, Part& waiting) {
      if (waiting.number < own.number) {
        std::swap(own, waiting);
      }
      own.value->Combine(*waiting.value);
    });
  }

  std::unique_ptr<T> Take() { return _merge.Take().value; }

 private:
  struct Part {
    std::unique_ptr<T> value;
    size_t number = 0;
  };

  std::atomic<size_t> _parts{0};
  PairwiseMerge<Part> _merge;
};

}  // namespace irs
