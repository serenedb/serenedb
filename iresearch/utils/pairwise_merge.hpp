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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <optional>
#include <utility>

namespace irs {

template<typename Run>
class PairwiseMerge {
 public:
  template<typename Merge>
  void Add(Run run, const Merge& merge) {
    while (auto other = LeaveOrTake(run)) {
      merge(run, *other);
    }
  }

  Run Take() {
    const absl::MutexLock lock{&_mutex};
    return std::exchange(_waiting, std::nullopt).value_or(Run{});
  }

 private:
  std::optional<Run> LeaveOrTake(Run& run) {
    const absl::MutexLock lock{&_mutex};
    if (!_waiting) {
      _waiting = std::move(run);
      return std::nullopt;
    }
    return std::exchange(_waiting, std::nullopt);
  }

  absl::Mutex _mutex;
  std::optional<Run> _waiting ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs
