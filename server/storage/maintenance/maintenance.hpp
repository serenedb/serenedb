////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <absl/functional/any_invocable.h>
#include <absl/status/status.h>

#include <atomic>
#include <cstddef>
#include <cstdint>

// Background-maintenance vocabulary shared by Store and the loops in
// search/task.hpp that drive it.
namespace sdb::search {

// Maintenance cadence, read by the background loops while an ALTER rewrites it.
struct TasksSettings {
  std::atomic_size_t compaction_interval_msec{};
  std::atomic_size_t compaction_max_segments{};
  std::atomic_size_t compaction_max_segments_bytes{};
  std::atomic_size_t compaction_floor_segment_bytes{};
};

// Outcome of a best-effort background compaction or cleanup: the *Impl worker
// throws, the *Unsafe wrapper converts it to a Status and the caller logs +
// counts it. A failure is never propagated past the caller.
struct ResultWithTime {
  absl::Status res;
  uint64_t time_ms;
};

struct MergeOutcome {
  absl::Status status;
  bool merged = false;
  uint64_t time_ms = 0;
};

using MergeDone = absl::AnyInvocable<void(const MergeOutcome&)>;

void WakeMaintenance() noexcept;

}  // namespace sdb::search
