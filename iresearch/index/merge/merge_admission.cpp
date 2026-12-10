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

#include "iresearch/index/merge/merge_admission.hpp"

#include <absl/algorithm/container.h>

#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/mutex.hpp>
#include <iresearch/storage/shared_object_cache.hpp>

#include "iresearch/utils/assert.hpp"

namespace irs {

void MergeWaker::Wake() {
  duckdb::vector<duckdb::InterruptState> blocked;
  {
    absl::MutexLock lock{&_mutex};
    if (!_state) {
      return;
    }
    duckdb::annotated_lock_guard<duckdb::annotated_mutex> guard{_state->lock};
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

duckdb::shared_ptr<MergeAdmission> MergeAdmission::Get(
  duckdb::DatabaseInstance& db) {
  return db.GetSharedObjectCache().GetOrBuild<MergeAdmission>(
    ObjectType(), [] { return duckdb::make_uniq<MergeAdmission>(); });
}

bool MergeAdmission::Admit(const std::shared_ptr<MergeWaker>& waker,
                           bool fits) {
  {
    absl::MutexLock lock{&_mutex};
    const auto waiting = absl::c_find(_waiting, waker.get());
    const bool waits = waiting != _waiting.end();
    if (fits ? waits || _waiting.empty() : _open == 0) {
      if (waits) {
        _waiting.erase(waiting);
      }
      ++_open;
      return true;
    }
    if (!fits && !waits) {
      _waiting.push_back(waker.get());
    }
    ParkLocked(waker);
  }
  if (!fits) {
    SDB_PARK_ONCE_ON_FAILURE("irs::MergeAdmission::Wait");
  }
  return false;
}

void MergeAdmission::Park(const std::shared_ptr<MergeWaker>& waker) {
  absl::MutexLock lock{&_mutex};
  ParkLocked(waker);
}

void MergeAdmission::Close() {
  absl::MutexLock lock{&_mutex};
  CloseLocked();
}

void MergeAdmission::Leave(const MergeWaker& waker, bool open) {
  {
    absl::MutexLock lock{&_mutex};
    std::erase(_waiting, &waker);
    if (open) {
      CloseLocked();
    }
  }
  Wake();
}

void MergeAdmission::Wake() {
  std::vector<std::shared_ptr<MergeWaker>> parked;
  {
    absl::MutexLock lock{&_mutex};
    parked.swap(_parked);
  }
  for (const auto& waker : parked) {
    waker->Wake();
  }
}

void MergeAdmission::ParkLocked(const std::shared_ptr<MergeWaker>& waker) {
  if (!absl::c_linear_search(_parked, waker)) {
    _parked.push_back(waker);
  }
}

void MergeAdmission::CloseLocked() {
  SDB_ASSERT(_open != 0);
  --_open;
}

}  // namespace irs
