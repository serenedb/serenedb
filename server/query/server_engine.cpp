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

#include <algorithm>
#include <cstdint>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/number_of_cores.hpp>
#include <string>
#include <string_view>

#include "catalog/directory.h"
#include "storage/storage.h"

ABSL_FLAG(uint64_t, cpu_threads, 0,
          "Executor pool size at process start. 0 = let server "
          "auto-detect from cpu_count. `SET GLOBAL threads = N` resizes the "
          "pool at runtime.");

ABSL_DECLARE_FLAG(std::string, max_temp_directory_size);

namespace sdb::server::query {
namespace {

void Configure(duckdb::RuntimeConfig& config, std::string_view client,
               const catalog::ServerDirectory& layout) {
  config.options.client_name = client;
  config.SetOptionByName("data_directory", duckdb::Value{layout.directory});
}

uint64_t ReadThreads() {
  auto threads = absl::GetFlag(FLAGS_cpu_threads);
  if (threads == 0) {
    threads = std::min<uint64_t>(irs::CountLogicalCores(),
                                 duckdb::TaskScheduler::MAX_WORKERS);
    absl::SetFlag(&FLAGS_cpu_threads, threads);
  }
  return threads;
}

}  // namespace

void ConfigureShell(duckdb::RuntimeConfig& config) {
  Configure(config, "shell", {});
}

void ConfigureServer(duckdb::RuntimeConfig& config) {
  const auto layout = ReadServerDirectory();
  Configure(config, "server", layout);
  config.SetOptionByName("temp_directory", duckdb::Value{layout.temp});
  if (const auto size = absl::GetFlag(FLAGS_max_temp_directory_size);
      !size.empty()) {
    config.SetOptionByName("max_temp_directory_size", duckdb::Value{size});
  }
  config.SetOptionByName("threads", duckdb::Value::UBIGINT(ReadThreads()));
  config.SetOptionByName("external_threads", duckdb::Value::UBIGINT(0));
}

}  // namespace sdb::server::query
