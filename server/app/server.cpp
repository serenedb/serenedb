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

#include "server/app/server.hpp"

#include <absl/flags/flag.h>
#include <absl/synchronization/notification.h>

#include <cstdlib>
#include <exception>
#include <memory>
#include <stop_token>
#include <thread>
#include <utility>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/system/crash_handler.hpp"
#include "iresearch/utils/system/remap_executable.hpp"
#include "server/app/async_runtime.hpp"
#include "server/app/build.hpp"
#include "server/app/command.hpp"
#include "server/app/engine.hpp"
#include "server/app/init.hpp"
#include "server/app/job_scheduler.hpp"
#include "server/app/process.hpp"
#include "server/app/signals.hpp"
#include "server/formats/copy/file_system.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/network/cancel_registry.hpp"
#include "server/network/server.hpp"
#include "server/parser/peg/compiled_grammar.hpp"
#include "server/replication/subscription_engine.hpp"
#include "server/session/settings/config.hpp"
#include "server/storage/storage.hpp"

ABSL_FLAG(bool, remap_executable, SDB_REMAP_EXECUTABLE,
          "Move the machine code the server uses into anonymous huge-page "
          "memory while it starts, so the code runs from huge pages. Off, the "
          "code stays in the pages of the executable. perf symbolizes the "
          "moved code from the /tmp/perf-<pid>.map the server writes when "
          "started with IRS_PERF_MAP=1. On by default in Release builds, and "
          "off in the others.");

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
  absl::Notification log_opened;
  std::jthread load_code{[&](std::stop_token stop) {
    const auto remap = irs::RemapExecutable(
      absl::GetFlag(FLAGS_remap_executable), SdbStartTable, std::move(stop));
    log_opened.WaitForNotification();
    SDB_DEBUG(STARTUP, remap.moved >> 20,
              " MB of machine code moved into huge pages",
              remap.stopped.empty() ? "" : "; stopped: ", remap.stopped);
  }};
  const std::jthread build_grammar{[] { duckdb::CompiledGrammar::Base(); }};
  duckdb::RegisterBuiltins(false);
  irs::AsyncRuntime runtime{ServerSettings(), &server::query::ConfigureServer};
  log_opened.Notify();
  SDB_INFO(STARTUP, "starting SereneDB ", SERENEDB_VERSION);
  duckdb::SetupModules();
  runtime.Files().RegisterSubSystem(
    std::make_unique<connector::SereneDBCopyFileSystem>());

  InitProcess(argv[0]);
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
