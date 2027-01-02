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

#include "server/replication/settings.hpp"

#include <algorithm>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::replication {
namespace {

template<typename Setting>
Setting::RETURN_TYPE Global() {
  return duckdb::Settings::Get<Setting>(irs::Runtime::Get().Config());
}

}  // namespace

int64_t WalReceiverTimeoutMillis() {
  return Global<duckdb::WalReceiverTimeoutSetting>();
}

int64_t WalReceiverStatusIntervalMillis() {
  return Global<duckdb::WalReceiverStatusIntervalSetting>();
}

int64_t WalRetrieveRetryIntervalMillis() {
  return Global<duckdb::WalRetrieveRetryIntervalSetting>();
}

uint32_t MaxSyncWorkersPerSubscription() {
  return Global<duckdb::MaxSyncWorkersPerSubscriptionSetting>();
}

uint32_t DefaultMaxLogicalReplicationWorkers() {
  const uint64_t threads = irs::CountLogicalCores();
  const uint64_t spare = duckdb::TaskScheduler::MAX_WORKERS > threads
                           ? duckdb::TaskScheduler::MAX_WORKERS - threads
                           : 0;
  return static_cast<uint32_t>(spare > 2 ? (spare - 1) / 2 : 1);
}

}  // namespace sdb::replication
