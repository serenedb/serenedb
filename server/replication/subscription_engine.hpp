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

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <yaclib/algo/wait_group.hpp>

#include "server/catalog/definition.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/subscription_progress.hpp"
#include "server/catalog/version.hpp"
#include "server/replication/apply_session.hpp"
#include "server/replication/sync_session.hpp"

namespace sdb::replication {

struct WorkerStatus {
  uint64_t received_lsn = 0;
  uint64_t flushed_lsn = 0;
  int64_t last_send_time = 0;
  int64_t last_receipt_time = 0;
  int64_t latest_end_time = 0;
};

struct SubscriptionStats {
  void Add(const ConflictCounters& conflicts) noexcept;

  uint64_t apply_error_count = 0;
  uint64_t sync_error_count = 0;
  uint64_t insert_exists = 0;
  uint64_t update_exists = 0;
  uint64_t update_missing = 0;
  uint64_t delete_missing = 0;
  uint64_t multiple_unique_conflicts = 0;
  int64_t stats_reset = 0;
};

struct SubscriptionError {
  std::string schema;
  std::string table;
  std::string message;
  int errcode = 0;
  int64_t time = 0;
};

class SubscriptionState final
  : public catalog::Progress,
    public std::enable_shared_from_this<SubscriptionState> {
 public:
  SubscriptionState(catalog::Oid subscription, catalog::ProgressValue value)
    : Progress{std::move(value)}, _subscription{subscription} {}

  std::optional<WorkerStatus> Worker() const ABSL_LOCKS_EXCLUDED(_run_mutex);
  SubscriptionStats Stats() const ABSL_LOCKS_EXCLUDED(_run_mutex);
  std::optional<SubscriptionError> LastError() const
    ABSL_LOCKS_EXCLUDED(_run_mutex);
  void ResetStats() ABSL_LOCKS_EXCLUDED(_run_mutex);
  bool IsRunning() const ABSL_LOCKS_EXCLUDED(_run_mutex);

  void Pause() noexcept ABSL_LOCKS_EXCLUDED(_run_mutex);
  void Resume() ABSL_LOCKS_EXCLUDED(_run_mutex);
  void Skipped() noexcept ABSL_LOCKS_EXCLUDED(_run_mutex);
  void Supervise() ABSL_LOCKS_EXCLUDED(_run_mutex);

  void Start() final { Changed(); }
  void Changed() final ABSL_LOCKS_EXCLUDED(_run_mutex);
  void Dropped() noexcept final { Pause(); }

 private:
  struct Current {
    catalog::VersionPtr stored;
    catalog::ObjectPtr object;
    catalog::ProgressValue progress;
  };

  struct Configuration {
    bool operator==(const Configuration&) const = default;

    std::shared_ptr<const catalog::Definition> definition;
    std::string name;
    std::string owner_name;
    catalog::Oid owner = 0;
    bool superuser = false;
    uint64_t skip = 0;
  };

  std::optional<Current> Enabled() const;
  static Configuration ConfigurationOf(const Current& current);
  static ReplicationTarget TargetOf(const Current& current,
                                    const Configuration& configuration);
  void Stop() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_run_mutex);
  bool Backoff(std::chrono::milliseconds delay) ABSL_LOCKS_EXCLUDED(_run_mutex);
  void Serve() ABSL_LOCKS_EXCLUDED(_run_mutex);
  void Disable(std::string_view name);

  const catalog::Oid _subscription;
  mutable absl::Mutex _run_mutex;
  std::optional<Configuration> _configuration ABSL_GUARDED_BY(_run_mutex);
  PgReplicationClient* _client ABSL_GUARDED_BY(_run_mutex) = nullptr;
  SubscriptionStats _stats ABSL_GUARDED_BY(_run_mutex);
  std::optional<SubscriptionError> _last_error ABSL_GUARDED_BY(_run_mutex);
  uint32_t _transient_failures ABSL_GUARDED_BY(_run_mutex) = 0;
  bool _supervised ABSL_GUARDED_BY(_run_mutex) = false;
  bool _paused ABSL_GUARDED_BY(_run_mutex) = false;
  bool _stopping ABSL_GUARDED_BY(_run_mutex) = false;
  bool _restart ABSL_GUARDED_BY(_run_mutex) = false;
};

class SubscriptionEngine final {
 public:
  static SubscriptionEngine* Instance() noexcept { return gInstance; }

  SubscriptionEngine();
  ~SubscriptionEngine();

  SubscriptionEngine(const SubscriptionEngine&) = delete;
  SubscriptionEngine& operator=(const SubscriptionEngine&) = delete;

  void Launch(std::shared_ptr<SubscriptionState> subscription);

 private:
  void Stop() noexcept;

  inline static SubscriptionEngine* gInstance = nullptr;

  yaclib::WaitGroup<> _workers{1};
};

}  // namespace sdb::replication
