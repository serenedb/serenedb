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

#include <cstddef>
#include <iresearch/common/optional_idx.hpp>
#include <iresearch/common/shared_ptr.hpp>
#include <iresearch/execution/physical_operator_states.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace irs {

class MergeWaker {
 public:
  explicit MergeWaker(duckdb::GlobalSourceState& state) noexcept
    : _state{&state} {}

  void Wake();
  void Detach() noexcept;

 private:
  absl::Mutex _mutex;
  duckdb::GlobalSourceState* _state ABSL_GUARDED_BY(_mutex);
};

class MergeAdmission final : public duckdb::ObjectCacheEntry {
 public:
  static constexpr std::string_view ObjectType() {
    return "sdb_merge_admission";
  }

  static duckdb::shared_ptr<MergeAdmission> Get(duckdb::DatabaseInstance& db);

  std::string GetObjectType() final { return std::string{ObjectType()}; }

  duckdb::optional_idx GetEstimatedCacheMemory() const final { return 0u; }

  [[nodiscard]] bool Admit(const std::shared_ptr<MergeWaker>& waker, bool fits);
  void Park(const std::shared_ptr<MergeWaker>& waker);
  void Close();
  void Leave(const MergeWaker& waker, bool open);
  void Wake();

 private:
  void ParkLocked(const std::shared_ptr<MergeWaker>& waker)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void CloseLocked() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  absl::Mutex _mutex;
  size_t _open ABSL_GUARDED_BY(_mutex) = 0;
  std::vector<std::shared_ptr<MergeWaker>> _parked ABSL_GUARDED_BY(_mutex);
  std::vector<const MergeWaker*> _waiting ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs
