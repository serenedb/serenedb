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
    auto own = std::make_unique<Run>(std::move(run));
    while (!TryLeave(own)) {
      if (const auto other = TakeWaiting()) {
        merge(*own, *other);
      }
    }
  }

  Run Take() {
    const auto last = TakeWaiting();
    return last ? std::move(*last) : Run{};
  }

 private:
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

}  // namespace irs
