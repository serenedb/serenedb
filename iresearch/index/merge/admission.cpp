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

#include "iresearch/index/merge/admission.hpp"

#include <absl/synchronization/mutex.h>

#include <vector>

#include "iresearch/io/cache/shared_object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/helper.hpp"

namespace irs {

void MergeWaker::Wake() {
  std::vector<duckdb::InterruptState> blocked;
  {
    absl::MutexLock lock{&_mutex};
    if (!_state) {
      return;
    }
    absl::MutexLock guard{_state->lock};
    blocked = _state->TakeBlockedTasks();
  }
  for (const auto& task : blocked) {
    task.Callback();
  }
}

void MergeWaker::Detach() noexcept {
  absl::MutexLock lock{&_mutex};
  _state = nullptr;
}

std::shared_ptr<MergeAdmission> MergeAdmission::Get() {
  return irs::Runtime::Get().SharedObjects().GetOrBuild<MergeAdmission>(
    {}, [] { return std::make_unique<MergeAdmission>(); });
}

void MergeAdmission::WakeParked() {
  if (const auto admission =
        irs::Runtime::Get().SharedObjects().Get<MergeAdmission>({})) {
    admission->Wake();
  }
}

bool MergeAdmission::Admit(const std::shared_ptr<MergeWaker>& waker,
                           bool fits) {
  {
    absl::MutexLock lock{&_mutex};
    const auto waiting = _waiting.find(waker.get());
    const bool waits = waiting != _waiting.end();
    if (fits ? waits || _waiting.empty() : _open == 0) {
      if (waits) {
        _waiting.erase(waiting);
      }
      ++_open;
      return true;
    }
    if (!fits && !waits) {
      _waiting.insert(waker.get());
    }
    _parked.insert(waker);
  }
  if (!fits) {
    SDB_PARK_ONCE_ON_FAILURE("irs::MergeAdmission::Wait");
  }
  return false;
}

bool MergeAdmission::Park(const std::shared_ptr<MergeWaker>& waker) {
  absl::MutexLock lock{&_mutex};
  _parked.insert(waker);
  return _waiting.empty();
}

void MergeAdmission::Close() {
  absl::MutexLock lock{&_mutex};
  CloseLocked();
}

void MergeAdmission::Leave(const MergeWaker& waker, bool open) {
  {
    absl::MutexLock lock{&_mutex};
    _waiting.erase(&waker);
    if (open) {
      CloseLocked();
    }
  }
  Wake();
}

void MergeAdmission::Wake() {
  containers::FlatHashSet<std::shared_ptr<MergeWaker>> parked;
  {
    absl::MutexLock lock{&_mutex};
    parked.swap(_parked);
  }
  for (const auto& waker : parked) {
    waker->Wake();
  }
}

void MergeAdmission::CloseLocked() {
  SDB_ASSERT(_open != 0);
  --_open;
}

}  // namespace irs
