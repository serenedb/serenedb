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

#include "iresearch/runtime/runtime.hpp"

#include <absl/flags/declare.h>
#include <absl/flags/flag.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <exception>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/logging/log_manager.hpp>
#include <iresearch/logging/logger.hpp>
#include <iresearch/logging/logging.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/parallel/task_scheduler.hpp>

#include "iresearch/utils/log.hpp"
#include "iresearch/utils/number_of_cores.hpp"

ABSL_DECLARE_FLAG(std::string, log_storage);
ABSL_DECLARE_FLAG(std::string, log_path);
ABSL_DECLARE_FLAG(std::string, log_level);

ABSL_FLAG(uint64_t, io_threads, 0,
          "IO threads for HTTP and pg-wire connections and for timers (0 = one "
          "per eight physical cores).");

namespace irs {
namespace {

duckdb::LogLevel ParseLogLevel(std::string_view raw) {
  auto s = absl::AsciiStrToLower(raw);
  if (s == "trace") {
    return duckdb::LogLevel::LOG_TRACE;
  }
  if (s == "debug") {
    return duckdb::LogLevel::LOG_DEBUG;
  }
  if (s == "info") {
    return duckdb::LogLevel::LOG_INFO;
  }
  if (s == "warn" || s == "warning") {
    return duckdb::LogLevel::LOG_WARNING;
  }
  if (s == "error") {
    return duckdb::LogLevel::LOG_ERROR;
  }
  if (s == "fatal") {
    return duckdb::LogLevel::LOG_FATAL;
  }
  return duckdb::LogConfig::DEFAULT_LOG_LEVEL;
}

void ConfigureDefaults(duckdb::DBConfig& config) {
  config.options.case_sensitive_database_names = true;
  config.SetOptionByName("preserve_identifier_case",
                         duckdb::Value{"lowercase"});
  config.SetOptionByName("disable_database_invalidation", duckdb::Value{true});
  config.SetOptionByName("explain_output_format", duckdb::Value{"SERVER"});
  // Dependency edges are built from what the binder resolved
  // (CreateInfo::dependencies), so the collection must be on for every bind.
  config.SetOptionByName("enable_view_dependencies",
                         duckdb::Value::BOOLEAN(true));
  config.SetOptionByName("enable_macro_dependencies",
                         duckdb::Value::BOOLEAN(true));
  // PostgreSQL's COPY ... TO writes no CSV header unless HEADER is given;
  // DuckDB's writer defaults it on.
  config.SetOptionByName("copy_csv_header_default",
                         duckdb::Value::BOOLEAN(false));
  // `/` between two integers truncates in PostgreSQL, where DuckDB produces a
  // DOUBLE. A client that wants DuckDB's reading can still SET this back per
  // session.
  config.SetOptionByName("integer_division", duckdb::Value::BOOLEAN(true));
  config.SetOptionByName("ieee_floating_point_ops",
                         duckdb::Value::BOOLEAN(false));
  config.SetOptionByName("preserve_insertion_order",
                         duckdb::Value::BOOLEAN(false));
}

std::shared_ptr<duckdb::DatabaseInstance> CreateDb(
  void (*configure)(duckdb::DBConfig&)) {
  duckdb::DBConfig config;
  ConfigureDefaults(config);
  if (configure) {
    configure(config);
  }

  auto db = duckdb::DuckDB::CreateEmpty(&config)->instance;
  // Attached iceberg tables read CURRENT metadata: the default txn-start
  // time travel errors out any catalog enumeration that walks a table
  // created after the reader's transaction began.
  if (duckdb::DBConfig::GetOptionByName("iceberg_use_metadata_log")) {
    db->config.SetOptionByName("iceberg_use_metadata_log",
                               duckdb::Value::BOOLEAN(false));
  }

  auto& manager = db->GetLogManager();

  duckdb::LogConfig cfg;
  cfg.enabled = true;
  cfg.storage = absl::AsciiStrToLower(absl::GetFlag(FLAGS_log_storage));
  cfg.level = ParseLogLevel(absl::GetFlag(FLAGS_log_level));
  try {
    manager.SetConfig(*db, cfg);
    if (cfg.storage == duckdb::LogConfig::FILE_STORAGE_NAME) {
      duckdb::case_insensitive_map_t<duckdb::Value> storage_config;
      storage_config["path"] = duckdb::Value(absl::GetFlag(FLAGS_log_path));
      manager.UpdateLogStorageConfig(*db, storage_config);
    }
  } catch (const std::exception& ex) {
    SDB_FATAL(STARTUP,
              "cannot set up the log: ", duckdb::ErrorData{ex}.RawMessage());
  }

  log::SetLogger(&manager.GlobalLogger());
  return db;
}

uint32_t IoThreads() {
  auto threads = static_cast<uint32_t>(absl::GetFlag(FLAGS_io_threads));
  if (threads == 0) {
    threads = static_cast<uint32_t>(
      std::max<int64_t>(1, (CountPhysicalCores() + 7) / 8));
    absl::SetFlag(&FLAGS_io_threads, threads);
  }
  return threads;
}

}  // namespace

Runtime::Runtime(void (*configure)(duckdb::DBConfig&))
  : _io{IoThreads()},
    _db{CreateDb(configure)},
    _background{duckdb::TaskScheduler::GetScheduler(*_db),
                duckdb::SchedulerClass::BACKGROUND} {
  SDB_ASSERT(!gInstance);
  _io.Start();
  gInstance = this;
}

Runtime::~Runtime() {
  RequestStop();
  _background.Drain();
  _db->Stop();
  _io.Stop();
  log::SetLogger(nullptr);
  gInstance = nullptr;
}

std::unique_ptr<duckdb::Connection> Runtime::CreateConnection() {
  return std::make_unique<duckdb::Connection>(*_db);
}

}  // namespace irs
