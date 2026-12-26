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

#include <atomic>
#include <cstdint>

namespace sdb::replication {

class WorkerSlots {
 public:
  static WorkerSlots& Get();

  void SetLimit(uint32_t limit);
  bool Acquire(const std::atomic<bool>& cancelled);
  uint32_t TryAcquire(uint32_t wanted);
  void Release(uint32_t count);
  void Wake();

 private:
  WorkerSlots();

  bool Ready(const std::atomic<bool>& cancelled) const
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  absl::Mutex _mutex;
  uint32_t _limit ABSL_GUARDED_BY(_mutex);
  uint32_t _used ABSL_GUARDED_BY(_mutex) = 0;
};

}  // namespace sdb::replication
