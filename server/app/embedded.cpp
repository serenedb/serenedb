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

#include "app/embedded.h"

#include <iresearch/main/database_manager.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <optional>

#include "jobs/scheduler.h"
#include "pg/connection_context.h"
#include "query/server_engine.h"
#include "runtime/runtime.h"
#include "storage/storage.h"

namespace sdb::app {
namespace {

struct Services {
  explicit Services(bool default_database)
    : storage{runtime, {.default_database = default_database}} {}

  Runtime runtime{ReadIoThreads()};
  Storage storage;
  JobScheduler jobs{runtime};
};

std::optional<Services> gServices;

}  // namespace

void StartEmbedded(bool default_database) {
  if (gServices) {
    return;
  }
  auto& engine = irs::DuckDBEngine::Instance();
  engine.Initialize(&server::query::ConfigureShellDBConfig);
  server::query::RegisterServerExtensions(engine.instance());
  gServices.emplace(default_database);
  if (default_database) {
    duckdb::DatabaseManager::Get(engine.instance())
      .SetDefaultDatabase(
        duckdb::Identifier{irs::StaticStrings::kDefaultDatabase});
  }
}

void StopEmbedded() {
  if (!gServices) {
    return;
  }
  gServices.reset();
  irs::DuckDBEngine::Instance().Shutdown();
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
