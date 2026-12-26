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

#include "iresearch/main/builtins.hpp"

#include "catalog/builtin.hpp"
#include "catalog/register_sources.hpp"
#include "connector/functions/functions.hpp"
#include "docs/docs_functions.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/main/secret/default_secrets.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/registry.hpp"
#include "pg/catalog/engine/registry.hpp"
#include "query/server_engine.hpp"
#include "replication/functions.hpp"
#include "replication/repl_source.hpp"

namespace duckdb {

void RegisterBuiltins(bool shell) {
  BuiltinFunctions loader{sdb::catalog::Builtins::Get()};
  RegisterDefaultFunctions(loader);
  RegisterCoreFunctions(loader);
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
  RegisterSpatial(loader);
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
  sdb::catalog::RegisterSourceLogs(irs::Runtime::Get().Logs());
}

}  // namespace duckdb
