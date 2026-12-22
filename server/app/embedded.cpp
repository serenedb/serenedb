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

#include "server/app/embedded.hpp"

#include "server/database/manager.hpp"
#include "server/database/runtime.hpp"
#include "server/catalog/static_strings.hpp"
#include <optional>

#include "server/app/job_scheduler.hpp"
#include "server/session/connection_context.hpp"
#include "server/database/server_engine.hpp"
#include "server/storage/storage.hpp"

namespace sdb::app {
namespace {

struct Services {
  Services(irs::Runtime& runtime, bool default_database)
    : storage{runtime, {.default_database = default_database}}, jobs{runtime} {}

  Storage storage;
  JobScheduler jobs;
};

std::optional<irs::Runtime> gRuntime;
std::optional<Services> gServices;

}  // namespace

void StartEmbedded(bool default_database) {
  if (gRuntime) {
    return;
  }
  auto& runtime = gRuntime.emplace(&server::query::ConfigureShellDBConfig);
  server::query::RegisterServerExtensions(runtime.Db());
  gServices.emplace(runtime, default_database);
  if (default_database) {
    duckdb::DatabaseManager::Get(runtime.Db())
      .SetDefaultDatabase(
        duckdb::Identifier{irs::StaticStrings::kDefaultDatabase});
  }
}

void StopEmbedded() {
  if (!gRuntime) {
    return;
  }
  gServices.reset();
  gRuntime.reset();
}

duckdb::DuckDB NewInstance(duckdb::DBConfig& config) {
  server::query::ConfigureShellDBConfig(config);
  config.create_client_context = [](duckdb::DatabaseInstance& db) {
    auto context = CreateClientContext(db);
    context->security.SetCurrentRole(*context,
                                     duckdb::DConstants::INVALID_INDEX);
    return context;
  };
  return duckdb::DuckDB{*duckdb::DuckDB::CreateEmpty(&config)->instance};
}

duckdb::DuckDB NewInstance() {
  duckdb::DBConfig config;
  return NewInstance(config);
}

}  // namespace sdb::app
