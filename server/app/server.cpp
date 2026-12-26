////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#include "app/server.hpp"

#include <absl/flags/flag.h>

#include <atomic>
#include <cstdlib>
#include <exception>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/main/builtins.hpp>
#include <iresearch/parser/peg/compiled_grammar.hpp>
#include <iresearch/runtime/async_runtime.hpp>
#include <iresearch/utils/crash_handler.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/remap_executable.hpp>
#include <memory>
#include <stop_token>
#include <thread>
#include <utility>

#include "app/command.hpp"
#include "app/process.hpp"
#include "connector/duckdb_copy_filesystem.hpp"
#include "jobs/scheduler.hpp"
#include "network/cancel_registry.hpp"
#include "network/server.hpp"
#include "query/server_engine.hpp"
#include "replication/subscription_engine.hpp"
#include "server/utils/build.hpp"
#include "server/utils/init.hpp"
#include "server/utils/signals.hpp"
#include "storage/storage.hpp"

ABSL_FLAG(bool, remap_executable, SDB_REMAP_EXECUTABLE,
          "Move the machine code the server uses into anonymous huge-page "
          "memory while it starts, so the code runs from huge pages. Off, the "
          "code stays in the pages of the executable. Released packages read "
          "it in the background either way, so the first queries after a cold "
          "start don't wait for it. perf symbolizes the moved code from the "
          "/tmp/perf-<pid>.map the server writes when started with "
          "IRS_PERF_MAP=1. On by default in Release builds, and off in the "
          "others.");

namespace sdb::app {
namespace {

int RunServer(int argc, char* argv[]) {
  return RunWithEngine(argc, argv, Serve);
}

SDB_COMMAND kServer{"server", &RunServer};

}  // namespace

int Serve() {
  auto server_config = ReadServerConfig();
  auto& runtime = irs::AsyncRuntime::Get();
  Storage storage{runtime, ReadStorageConfig()};
  {
    network::CancelRegistry cancel;
    replication::SubscriptionEngine subscriptions;
    JobScheduler jobs{runtime, &cancel};
    Server network{runtime.IoPool(), std::move(server_config), cancel};
    SDB_INFO(STARTUP, "SereneDB is ready for business. Have fun!");
    irs::CrashHandler::SetState("running");
    WaitForShutdown();
    irs::CrashHandler::SetState("stopping");
  }
  return storage.Close() ? EXIT_SUCCESS : EXIT_FAILURE;
}

int RunWithEngine(int argc, char* argv[], absl::FunctionRef<int()> body) {
  ParseOptions(argc, argv);
  irs::ExecutableRemap remap;
  std::atomic_flag remapped_or_log_open;
  const auto log_remap = [&] {
    if (remapped_or_log_open.test_and_set()) {
      SDB_DEBUG(STARTUP, remap.moved >> 20,
                " MB of machine code moved into huge pages",
                remap.stopped.empty() ? "" : "; stopped: ", remap.stopped);
    }
  };
  std::jthread load_code{[&](std::stop_token stop) {
    remap = irs::RemapExecutable(absl::GetFlag(FLAGS_remap_executable),
                                 SdbStartTable, std::move(stop));
    log_remap();
  }};
  const std::jthread build_grammar{[] { duckdb::CompiledGrammar::Base(); }};
  duckdb::RegisterBuiltins(false);
  irs::AsyncRuntime runtime{&server::query::ConfigureServer};
  SDB_INFO(STARTUP, "starting SereneDB ", SERENEDB_VERSION);
  duckdb::SetupModules();
  runtime.Files().RegisterSubSystem(
    std::make_unique<connector::SereneDBCopyFileSystem>());

  InitProcess(argv[0]);
  log_remap();
  auto rc = EXIT_FAILURE;
  try {
    irs::CrashHandler::installCrashHandler();
    signals::InstallShutdownHandlers();
    irs::CrashHandler::SetState("starting");
    rc = body();
  } catch (const std::exception& ex) {
    SDB_ERROR(GENERAL, "serened terminated because of an exception: ",
              duckdb::ErrorData{ex}.RawMessage());
  } catch (...) {
    SDB_ERROR(GENERAL,
              "serened terminated because of an exception of unknown type");
  }
  load_code.request_stop();
  load_code.join();
  SDB_INFO(GENERAL, "SereneDB is shut down");
  return rc;
}

}  // namespace sdb::app
