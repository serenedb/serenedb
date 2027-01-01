////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <absl/cleanup/cleanup.h>

#include <atomic>
#include <cstdint>

#include "iresearch/parallel/task_scheduler.hpp"

namespace irs {

class JointWork {
 public:
  template<typename Work>
  void Join(uint32_t parts, Work&& work) {
    if (_taken.load(std::memory_order_relaxed) < parts) {
      uint32_t taken = 0;
      bool is_done = false;
      const absl::Cleanup count = [&] {
        if (!is_done) {
          _failed.store(true, std::memory_order_relaxed);
        }
        if (taken != 0 &&
            _finished.fetch_add(taken, std::memory_order_acq_rel) + taken ==
              parts) {
          _finished.notify_all();
        }
      };
      work([&] {
        const auto part = _taken.fetch_add(1, std::memory_order_relaxed);
        taken += part < parts;
        return part;
      });
      is_done = true;
    }
    Await(parts);
  }

  bool Failed() const noexcept {
    return _failed.load(std::memory_order_relaxed);
  }

 private:
  void Await(uint32_t parts) {
    for (auto finished = _finished.load(std::memory_order_acquire);
         finished != parts;
         finished = _finished.load(std::memory_order_acquire)) {
      const bool first = _waiters.fetch_add(1, std::memory_order_relaxed) == 0;
      {
        const duckdb::TaskScheduler::BlockingScope blocking{first};
        _finished.wait(finished, std::memory_order_acquire);
      }
      _waiters.fetch_sub(1, std::memory_order_relaxed);
    }
  }

  std::atomic_uint32_t _taken = 0;
  std::atomic_uint32_t _finished = 0;
  std::atomic_uint32_t _waiters = 0;
  std::atomic_bool _failed = false;
};

}  // namespace irs
