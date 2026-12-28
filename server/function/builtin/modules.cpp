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

#include "server/function/builtin/modules.hpp"

#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/meta/registry.hpp"
#include "server/app/engine.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/pg_catalog/functions/replication.hpp"
#include "server/catalog/sdb/functions/docs.hpp"
#include "server/catalog/secret/default_secrets.hpp"
#include "server/catalog/system/registry.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/register.hpp"
#include "server/remote/register.hpp"
#include "server/replication/change_batch.hpp"
#include "server/session/log_types.hpp"

namespace duckdb {

void RegisterBuiltins(bool shell) {
  BuiltinFunctions loader{sdb::catalog::Builtins::Get()};
  RegisterDefaultFunctions(loader);
  RegisterParquet(loader);
#ifdef SDB_TPC_EXTENSIONS
  RegisterTpch(loader);
  RegisterTpcds(loader);
#endif
  RegisterJson(loader);
  RegisterHttpSecrets(loader);
  RegisterHttpfs(loader);
  RegisterAvro(loader);
  RegisterAutocomplete(loader);
  RegisterIcu(loader);
  RegisterInet(loader);
  RegisterAzure(loader);
  RegisterOsm(loader);
  RegisterFlatGeobuf(loader);
  RegisterShapefile(loader);
  RegisterMarkdown(loader);
  RegisterArrow(loader);
  sdb::catalog::RegisterSources(loader);
  RegisterIceberg(loader);
  RegisterPostgresScanner(loader);
  RegisterClickhouseScanner(loader);
  if (shell) {
    RegisterShell(loader);
  }

  sdb::connector::RegisterFunctions(loader);
  sdb::docs::RegisterDocsFunctions(loader);
  sdb::replication::RegisterReplicationSourceFunction(loader);
  sdb::replication::RegisterReplicationFunctions(loader);
  using SqlFunctions = irs::Registry<sdb::server::query::SqlFunctions>;
  for (const auto name : SqlFunctions::Names()) {
    SqlFunctions::Find(name)->register_functions(loader);
  }
  sdb::pg::RegisterSystemCatalog(loader);
  loader.Close();
}

void SetupModules() {
  SetupHttpfs();
  SetupAzure();
  auto& logs = irs::Runtime::Get().Logs();
  RegisterLogTypes(logs);
  sdb::catalog::RegisterSourceLogs(logs);
}

}  // namespace duckdb
