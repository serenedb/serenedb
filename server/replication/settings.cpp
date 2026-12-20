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

#include "replication/settings.h"

#include <algorithm>
#include <iresearch/main/config.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <string_view>
#include <thread>

#include "query/config.h"
#include "query/config_variable_names.h"

namespace sdb::replication {
namespace {

duckdb::Value Global(std::string_view name) {
  return GetGlobalSetting(duckdb::DBConfig::GetConfig(irs::Runtime::Get().Db()),
                          name);
}

int64_t Millis(std::string_view name) {
  return duckdb::DBConfig::ParseDurationMillis(name, Global(name).ToString(),
                                               1);
}

}  // namespace

int64_t WalReceiverTimeoutMillis() {
  return Millis(kWalReceiverTimeoutSetting);
}

int64_t WalReceiverStatusIntervalMillis() {
  return Millis(kWalReceiverStatusIntervalSetting);
}

int64_t WalRetrieveRetryIntervalMillis() {
  return Millis(kWalRetrieveRetryIntervalSetting);
}

uint32_t MaxSyncWorkersPerSubscription() {
  return Global(kMaxSyncWorkersPerSubscriptionSetting).GetValue<uint32_t>();
}

uint32_t DefaultMaxLogicalReplicationWorkers() {
  const uint64_t threads = std::max(std::thread::hardware_concurrency(), 1U);
  const uint64_t spare = duckdb::TaskScheduler::MAX_WORKERS > threads
                           ? duckdb::TaskScheduler::MAX_WORKERS - threads
                           : 0;
  return static_cast<uint32_t>(spare > 2 ? (spare - 1) / 2 : 1);
}

}  // namespace sdb::replication
