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

#include <exception>
#include <iresearch/common/case_insensitive_map.hpp>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/virtual_file_system.hpp>
#include <iresearch/main/settings.hpp>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/utils/log.hpp"

ABSL_DECLARE_FLAG(std::string, log_storage);
ABSL_DECLARE_FLAG(std::string, log_path);
ABSL_DECLARE_FLAG(std::string, log_level);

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

duckdb::MemoryFileSystem& AddMemoryFiles(duckdb::RuntimeConfig& config) {
  auto files = std::make_unique<duckdb::MemoryFileSystem>(
    duckdb::MemoryFileBacking::BLOCKS);
  auto& result = *files;
  config.file_system->RegisterSubSystem(std::move(files));
  return result;
}

void OpenLog(duckdb::LogManager& logs) {
  duckdb::LogConfig config;
  config.enabled = true;
  config.storage = absl::AsciiStrToLower(absl::GetFlag(FLAGS_log_storage));
  config.level = ParseLogLevel(absl::GetFlag(FLAGS_log_level));
  try {
    logs.SetConfig(config);
    if (config.storage == duckdb::LogConfig::FILE_STORAGE_NAME) {
      duckdb::case_insensitive_map_t<duckdb::Value> storage;
      storage["path"] = duckdb::Value{absl::GetFlag(FLAGS_log_path)};
      logs.UpdateLogStorageConfig(storage);
    }
  } catch (const std::exception& ex) {
    SDB_FATAL(STARTUP,
              "cannot set up the log: ", duckdb::ErrorData{ex}.RawMessage());
  }
  log::SetLogger(&logs.GlobalLogger());
}

}  // namespace

Runtime::Runtime(void (*configure)(duckdb::RuntimeConfig&))
  : _config{configure},
    _memory_files{AddMemoryFiles(_config)},
    _buffers{_config.options.temporary_directory} {
  _file_cache.SetEnabled(
    duckdb::Settings::Get<duckdb::EnableExternalFileCacheSetting>(_config));
  OpenLog(_logs);
  _scheduler.SetThreads(
    _config.options.maximum_threads,
    duckdb::Settings::Get<duckdb::ExternalThreadsSetting>(_config));
  _scheduler.SetAsyncThreads(
    duckdb::RuntimeConfig::GetSystemMaxAsyncThreads(*_config.file_system));
  gStarted = this;
  _scheduler.RelaunchThreads();
}

Runtime::~Runtime() {
  StopScheduler();
  gStarted = nullptr;
  log::SetLogger(nullptr);
  _object_cache.Close();
  _memory_files.Clear();
}

void Runtime::StopScheduler() {
  _file_cache.StopFetching();
  _scheduler.Join();
}

}  // namespace irs
