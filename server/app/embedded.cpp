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

#include "app/embedded.hpp"

#include <iresearch/main/builtins.hpp>
#include <iresearch/main/settings.hpp>
#include <iresearch/runtime/async_runtime.hpp>
#include <optional>

#include "jobs/scheduler.hpp"
#include "query/server_engine.hpp"
#include "storage/storage.hpp"

namespace sdb::app {
namespace {

struct Services {
  Services(irs::AsyncRuntime& runtime, bool default_database)
    : storage{runtime, {.default_database = default_database}},
      jobs{runtime, nullptr} {}

  Storage storage;
  JobScheduler jobs;
};

std::optional<irs::AsyncRuntime> gRuntime;
std::optional<Services> gServices;

void ConfigureUnredactedShell(duckdb::RuntimeConfig& config) {
  server::query::ConfigureShell(config);
  config.SetOptionByName(duckdb::AllowUnredactedSecretsSetting::Name,
                         duckdb::Value::BOOLEAN(true));
}

}  // namespace

void StartEmbedded(bool default_database, bool unredacted_secrets) {
  if (gRuntime) {
    return;
  }
  duckdb::RegisterBuiltins(true);
  auto& runtime =
    gRuntime.emplace(unredacted_secrets ? &ConfigureUnredactedShell
                                        : &server::query::ConfigureShell);
  duckdb::SetupModules();
  gServices.emplace(runtime, default_database);
}

void StopEmbedded() {
  gServices.reset();
  gRuntime.reset();
}

}  // namespace sdb::app
