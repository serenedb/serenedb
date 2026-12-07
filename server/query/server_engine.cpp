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

#include "query/server_engine.h"

#include <absl/flags/declare.h>
#include <absl/flags/flag.h>

#include <duckdb.hpp>
#include <duckdb/catalog/default/default_functions.hpp>
#include <duckdb/catalog/default/default_types.hpp>
#include <duckdb/catalog/default/default_views.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/execution/index/index_type_set.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <duckdb/parser/expression/function_expression.hpp>

#include "catalog/boot.h"
#include "catalog/entry/inverted_index.h"
#include "catalog/secret_store.h"
#include "connector/duckdb_pg_binary_copy.h"
#include "connector/duckdb_pg_text_copy.h"
#include "connector/duckdb_physical_create_index.h"
#include "connector/duckdb_reindex_function.h"
#include "connector/duckdb_storage_extension.h"
#include "connector/duckdb_vacuum_function.h"
#include "connector/functions/ai/ai.h"
#include "connector/functions/array.h"
#include "connector/functions/backup.h"
#include "connector/functions/catalog_introspect.h"
#include "connector/functions/encode_key.h"
#include "connector/functions/es.h"
#include "connector/functions/formatting.h"
#include "connector/functions/hash.h"
#include "connector/functions/jobs.h"
#include "connector/functions/json.h"
#include "connector/functions/markdown_render.h"
#include "connector/functions/math.h"
#include "connector/functions/metrics.h"
#include "connector/functions/otel.h"
#include "connector/functions/search.h"
#include "connector/functions/stack_trace.h"
#include "connector/functions/string.h"
#include "connector/iresearch_replacement_scan.h"
#include "connector/scan/scan_function.h"
#include "docs/docs_functions.h"
#include "formats/pg_value_decoder.h"
#include "pg/catalog/engine/registry.h"
#include "pg/catalog/engine/scan_function.h"
#include "pg/catalog/functions/functions.h"
#include "pg/connection_context.h"
#include "pg/types/mapping.h"
#include "pg/types/register.h"
#include "query/config.h"
#include "query/config_variable_names.h"
#include "replication/functions.h"
#include "replication/repl_source.h"
#include "server/utils/build.h"
#include "server/utils/build_info.h"
#include "server/utils/number_of_cores.h"
#include "storage/storage.h"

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
  duckdb::FunctionExpression::SetBuiltinPrefix({});
  config.options.system_object_prefix = "sdb_";
  config.options.product_name = "SereneDB";
  config.options.product_version = SERENEDB_VERSION;
  config.options.product_source_id = build::Commit();
  config.options.manage_extensions = false;
  for (const std::string_view name : {
         "duckdb_api",
         "allow_community_extensions",
         "allow_extension_repositories",
         "allow_extensions_metadata_mismatch",
         "allow_unsigned_extensions",
         "autoinstall_extension_repository",
         "autoinstall_known_extensions",
         "autoload_known_extensions",
         "custom_extension_repository",
         "extension_directories",
         "extension_directory",
         "extension_repository_directory",
       }) {
    config.hidden_settings.emplace(name);
  }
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
  config.copy_to_written_type = sdb::pg::ColumnarWrittenType;
  config.create_postgres_decoder = sdb::formats::MakePostgresDecoder;
  connector::RegisterSereneDBStorage(config);
  connector::RegisterConfigVariables(config);
  config.AddExtensionOption(
    duckdb::Identifier{"data_directory"}, "Shows the server directory.",
    duckdb::LogicalType::VARCHAR, duckdb::Value{layout.directory}, nullptr,
    nullptr, duckdb::SetScope::AUTOMATIC, true, false, true,
    duckdb::SettingAccess{duckdb::SettingContext::INTERNAL, true});
  connector::RegisterIResearchReplacementScan(config);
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
    threads = std::min<uint64_t>(CountLogicalCores(),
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

  connector::RegisterVacuumFunction(db);

  connector::RegisterReindexFunction(db);

  connector::RegisterPgBinaryCopyFunction(db);

  connector::RegisterPgTextCopyFunctions(db);
  replication::RegisterReplicationSourceFunction(db);
  replication::RegisterReplicationFunctions(db);

  connector::RegisterSearchFunctions(db);

  connector::RegisterIResearchScanFunction(db);

  pg::RegisterSystemTableScanFunction(db);

  connector::RegisterSereneDBOptimizers(db);

  for (const auto name : Registry<SqlFunctions>::Names()) {
    Registry<SqlFunctions>::Find(name)->register_functions(db);
  }

  duckdb::IndexType inverted;
  inverted.name = catalog::kInvertedIndexTypeName;
  inverted.create_plan = &connector::SereneDBCreateIndexPlan;
  db.config.GetIndexTypes().RegisterIndexType(inverted);

  // Parse and cache system functions/views for serving from our attached
  // catalog.
  auto parser = duckdb::Parser::GetBuiltinParser();
  pg::InitSystemTables();
  pg::InitSystemFunctions(db, parser);
  pg::InitSystemViews(parser);
}

}  // namespace sdb::server::query
