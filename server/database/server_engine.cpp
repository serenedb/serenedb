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

#include "server/database/server_engine.hpp"

#include <absl/flags/declare.h>
#include <absl/flags/flag.h>

#include "server/catalog/system/default_functions.hpp"
#include "server/catalog/system/default_types.hpp"
#include "server/catalog/system/default_views.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "server/database/engine.hpp"
#include "server/execution/index/type.hpp"
#include "server/database/builtins.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "server/parser/expression/function.hpp"
#include "server/formats/values/postgres_decoder.hpp"
#include "server/catalog/types/mapping.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"

#include "server/catalog/store/boot.hpp"
#include "server/catalog/entry/inverted_index.hpp"
#include "server/catalog/secret/store.hpp"
#include "server/formats/binary/copy.hpp"
#include "server/formats/csv/copy.hpp"
#include "server/execution/index/create_index.hpp"
#include "server/execution/index/reindex.hpp"
#include "server/catalog/store/inverted_storages.hpp"
#include "server/function/ai/ai.hpp"
#include "server/function/scalar/list/pg_array.hpp"
#include "server/catalog/pg_catalog/functions/backup.hpp"
#include "server/catalog/sdb/functions/catalog_introspect.hpp"
#include "server/function/scalar/generic/encode_key.hpp"
#include "server/function/table/es.hpp"
#include "server/function/scalar/string/pg_formatting.hpp"
#include "server/function/scalar/generic/hash_city64.hpp"
#include "server/catalog/sdb/functions/jobs.hpp"
#include "server/function/scalar/json/pg_json.hpp"
#include "server/function/scalar/markdown/render.hpp"
#include "server/function/scalar/math/pg_math.hpp"
#include "server/function/scalar/metrics.hpp"
#include "server/function/table/otel.hpp"
#include "server/function/search/search.hpp"
#include "server/catalog/sdb/functions/stack_trace.hpp"
#include "server/function/scalar/string/pg_string.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/catalog/sdb/functions/docs.hpp"
#include "server/catalog/system/registry.hpp"
#include "server/catalog/system/scan_function.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/session/connection_context.hpp"
#include "server/function/types/register.hpp"
#include "server/session/settings/config.hpp"
#include "server/session/settings/config_variable_names.hpp"
#include "server/catalog/pg_catalog/functions/replication.hpp"
#include "server/replication/repl_source.hpp"
#include "server/storage/storage.hpp"

extern "C" const duckdb::DefaultType* duckdb_external_types(
  duckdb::idx_t* count) {
  const auto types = sdb::pg::ExternalTypes();
  *count = types.size();
  return types.data();
}

ABSL_FLAG(uint64_t, cpu_threads, 0,
          "Executor pool size at process start. 0 = let server "
          "auto-detect from cpu_count. `SET GLOBAL threads = N` resizes the "
          "pool at runtime.");

ABSL_DECLARE_FLAG(std::string, max_temp_directory_size);

namespace sdb::server::query {
namespace {

void ConfigureEngineDBConfig(duckdb::DBConfig& config,
                             const catalog::ServerDirectory& layout) {
  config.options.client_name = "server";
  for (const std::string_view name : {
         "azure_credential_chain",
         "azure_proxy_password",
         "azure_proxy_user_name",
         "azure_storage_connection_string",
         "extra_http_headers",
         "http_proxy_password",
         "http_proxy_username",
         "pg_oauth_token",
         "s3_access_key_id",
         "s3_secret_access_key",
         "s3_session_token",
       }) {
    config.credential_settings.emplace(name);
  }
  config.create_internal_catalog = [layout](duckdb::AttachedDatabase& db) {
    return catalog::CreateInternalCatalog(db, layout);
  };
  config.create_client_context = CreateClientContext;
  config.create_secret_storage = catalog::CreateSecretStorage;
  config.copy_to_written_type = irs::pg::ColumnarWrittenType;
  config.create_postgres_decoder = irs::pg::MakePostgresDecoder;
  config.SetOptionByName("data_directory", duckdb::Value{layout.directory});
}

}  // namespace

void ConfigureShellDBConfig(duckdb::DBConfig& config) {
  ConfigureEngineDBConfig(config, {});
}

void ConfigureServerDBConfig(duckdb::DBConfig& config) {
  const auto layout = ReadServerDirectory();
  ConfigureEngineDBConfig(config, layout);
  config.SetOptionByName("temp_directory", duckdb::Value{layout.temp});
  if (const auto size = absl::GetFlag(FLAGS_max_temp_directory_size);
      !size.empty()) {
    config.SetOptionByName("max_temp_directory_size", duckdb::Value{size});
  }
  config.SetOptionByName(
    "secret_directory",
    duckdb::Value{duckdb::FileSystem::JoinPath(layout.temp, "secrets")});
  // DuckDB's own auto-detect uses std::thread::hardware_concurrency(), which
  // ignores cgroup CPU limits and would over-thread in a container. Pin it to
  // our cgroup-aware logical core count when unset, and publish the resolved
  // value into the flag.
  auto threads = absl::GetFlag(FLAGS_cpu_threads);
  if (threads == 0) {
    threads = std::min<uint64_t>(irs::CountLogicalCores(),
                                 duckdb::TaskScheduler::MAX_WORKERS);
    absl::SetFlag(&FLAGS_cpu_threads, threads);
  }
  config.SetOptionByName("threads", duckdb::Value::UBIGINT(threads));
  // serenedb runs every query on the internal pool (sessions are scheduled as
  // tasks; the driver is itself a pool worker), so there is no external thread
  // feeding the scheduler. Default external_threads=1 would over-count
  // parallelism by one and make `threads`/`cpu_threads` resolve to N-1 internal
  // workers; zero makes the count exact and `threads=1` a true single worker.
  // Sessions run as tasks on that pool, so it must never be left empty.
  config.SetOptionByName("external_threads", duckdb::Value::UBIGINT(0));
}

namespace {

void RegisterEngineModules(duckdb::DatabaseInstance& db) {
  connector::RegisterPgMathFunctions(db);

  connector::RegisterPgFormattingFunctions(db);

  connector::RegisterHashFunctions(db);

  connector::RegisterKeyEncodingFunctions(db);

  pg::RegisterTypes(db);

  connector::RegisterPgStringFunctions(db);

  connector::RegisterPgArrayFunctions(db);

  connector::RegisterPgJsonFunctions(db);

  connector::RegisterMetricsFunctions(db);

  connector::RegisterMarkdownRenderFunctions(db);

  docs::RegisterDocsFunctions(db);

  connector::RegisterAIFunctions(db);
}

}  // namespace

void RegisterServerExtensions(duckdb::DatabaseInstance& db) {
  RegisterEngineModules(db);

  pg::RegisterFunctions(db);

  connector::RegisterEsFunctions(db);

  connector::RegisterOtelFunctions(db);

  connector::RegisterBackupFunctions(db);

  connector::RegisterCatalogIntrospectFunctions(db);

  connector::RegisterJobFunctions(db);

  connector::RegisterStackTraceFunction(db);

  connector::RegisterReindexFunction(db);

  connector::RegisterPgBinaryCopyFunction(db);

  connector::RegisterPgTextCopyFunctions(db);
  replication::RegisterReplicationSourceFunction(db);
  replication::RegisterReplicationFunctions(db);

  connector::RegisterSearchFunctions(db);

  connector::RegisterIResearchScanFunction(db);

  pg::RegisterSystemTableScanFunction(db);

  for (const auto name : irs::Registry<SqlFunctions>::Names()) {
    irs::Registry<SqlFunctions>::Find(name)->register_functions(db);
  }

  // Parse and cache system functions/views for serving from our attached
  // catalog.
  auto parser = duckdb::Parser::GetBuiltinParser();
  pg::InitSystemTables();
  pg::InitSystemFunctions(db, parser);
  pg::InitSystemViews(parser);
}

}  // namespace sdb::server::query

duckdb::IndexType& duckdb::InvertedIndexType() {
  static auto type = [] {
    duckdb::IndexType result;
    result.name = sdb::catalog::kInvertedIndexTypeName;
    result.create_plan = &sdb::connector::SereneDBCreateIndexPlan;
    return result;
  }();
  return type;
}
