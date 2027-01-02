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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include <yaclib/algo/wait_group.hpp>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "server/app/async_runtime.hpp"
#include "server/app/run_history.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/login.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/transactions.hpp"
#include "server/catalog/version.hpp"
#include "server/network/cancel_registry.hpp"

namespace sdb {

void VerifySchedule(const catalog::JobSchedule& schedule);

struct JobRunRecord {
  catalog::Oid place_oid = 0;
  catalog::Oid job_oid = 0;
  std::string place;
  std::string schema;
  std::string name;
  std::string error;
  duckdb::timestamp_t start;
  duckdb::timestamp_t finish;
  bool manual = false;
  bool success = false;
};

struct JobStatus {
  duckdb::timestamp_t next_run;
  uint64_t run_count = 0;
  uint64_t failure_count = 0;
  JobRunRecord last_run;
  uint32_t running = 0;
  bool scheduled = false;
};

class JobState final : public catalog::Running,
                       public std::enable_shared_from_this<JobState> {
 public:
  JobState(catalog::Oid job, catalog::Oid login,
           std::weak_ptr<catalog::SessionObjects> session)
    : _job{job}, _login{login}, _session{std::move(session)} {}

  JobStatus Status() const ABSL_LOCKS_EXCLUDED(_mutex);
  void Execute(duckdb::ClientContext& caller, const catalog::Object& job)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void Fire(uint64_t timer) ABSL_LOCKS_EXCLUDED(_mutex);
  void End() noexcept ABSL_LOCKS_EXCLUDED(_mutex);
  void AwaitRuns() ABSL_LOCKS_EXCLUDED(_mutex);

  void Start() final { Changed(); }
  void Changed() final ABSL_LOCKS_EXCLUDED(_mutex);
  void Dropped() noexcept final { End(); }

 private:
  struct Work;

  catalog::VersionPtr Newest() const;
  Work WorkOf(const catalog::CatalogVersion& version,
              const catalog::Object& job) const;
  bool Ended() const ABSL_LOCKS_EXCLUDED(_mutex);
  bool IsCurrent(uint64_t timer) const ABSL_LOCKS_EXCLUDED(_mutex);
  void Arm() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  irs::pg::SqlErrorData Run(Work work, duckdb::ClientContext* caller,
                            uint64_t timer) ABSL_LOCKS_EXCLUDED(_mutex);
  catalog::Login LoginOf(const Work& work) const;
  void RunWork(Work& work, duckdb::ClientContext* caller)
    ABSL_LOCKS_EXCLUDED(_mutex);

  const catalog::Oid _job;
  const catalog::Oid _login;
  const std::weak_ptr<catalog::SessionObjects> _session;
  mutable absl::Mutex _mutex;
  catalog::JobSchedule _schedule ABSL_GUARDED_BY(_mutex);
  JobStatus _status ABSL_GUARDED_BY(_mutex);
  uint64_t _timer ABSL_GUARDED_BY(_mutex) = 0;
  bool _suspended ABSL_GUARDED_BY(_mutex) = false;
  bool _ended ABSL_GUARDED_BY(_mutex) = false;
  std::vector<std::shared_ptr<network::CancelToken>> _runs
    ABSL_GUARDED_BY(_mutex);
};

class JobScheduler final {
 public:
  static JobScheduler* Instance() noexcept { return gInstance; }

  JobScheduler(irs::AsyncRuntime& runtime, network::CancelRegistry* cancel);
  ~JobScheduler();

  JobScheduler(const JobScheduler&) = delete;
  JobScheduler& operator=(const JobScheduler&) = delete;

  network::CancelRegistry* GetCancelRegistry() const noexcept {
    return _cancel;
  }

  void Arm(std::shared_ptr<JobState> job, uint64_t timer,
           duckdb::timestamp_t at);
  void RunStarted() { _runs.Add(); }
  void RunEnded() noexcept { _runs.Done(); }
  void AddToHistory(const JobRunRecord& run);
  std::vector<JobRunRecord> GetHistory();

 private:
  void Stop() noexcept;

  inline static JobScheduler* gInstance = nullptr;

  irs::AsyncRuntime& _runtime;
  network::CancelRegistry* const _cancel;
  yaclib::WaitGroup<> _runs{1};
  utils::RunHistory<JobRunRecord> _history;
};

std::shared_ptr<catalog::Running> MakeJob(duckdb::ClientContext* context,
                                          catalog::Oid job);
void EndJobs(const catalog::SessionObjects& session) noexcept;

}  // namespace sdb
