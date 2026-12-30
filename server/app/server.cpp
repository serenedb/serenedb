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

#include <cstddef>
#include <cstdlib>
#include <exception>
#include <memory>
#include <utility>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/memory/heap.hpp"
#include "iresearch/utils/system/crash_handler.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"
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
#include "server/replication/subscription_engine.hpp"
#include "server/session/settings/config.hpp"
#include "server/storage/storage.hpp"

ABSL_FLAG(bool, remap_executable, SDB_REMAP_EXECUTABLE,
          "Copy the server's machine code into anonymous huge-page memory at "
          "startup, so the first queries after a cold start pay no code page "
          "faults and the code runs from huge pages. Off, the machine code is "
          "locked in memory instead, or pre-read where locking is not "
          "permitted. Read-only data is pre-read either way. perf symbolizes "
          "the remapped code from the /tmp/perf-<pid>.map the server writes "
          "when started with IRS_PERF_MAP=1. On by default in Release builds, "
          "and off in the others.");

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
    duckdb::Heap::ReserveAddressSpace();
    WaitForShutdown();
    irs::CrashHandler::SetState("stopping");
  }
  return storage.Close() ? EXIT_SUCCESS : EXIT_FAILURE;
}

int RunWithEngine(int argc, char* argv[], absl::FunctionRef<int()> body) {
  ParseOptions(argc, argv);
  const auto remap =
    irs::RemapExecutable(absl::GetFlag(FLAGS_remap_executable),
                         static_cast<size_t>(irs::CountLogicalCores()));
  duckdb::RegisterBuiltins(false);
  irs::AsyncRuntime runtime{ServerSettings(), &server::query::ConfigureServer};
  SDB_INFO(STARTUP, "starting SereneDB ", SERENEDB_VERSION);
  duckdb::SetupModules();
  runtime.Files().RegisterSubSystem(
    std::make_unique<connector::SereneDBCopyFileSystem>());

  InitProcess(argv[0]);
  SDB_DEBUG(STARTUP, "executable memory: ", remap.remapped >> 20,
            " MB of machine code remapped into anonymous huge-page memory, ",
            remap.locked >> 20, " MB locked, ", remap.populated >> 20,
            " MB pre-read",
            remap.skipped.empty() ? "" : "; remap skipped: ", remap.skipped);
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
  SDB_INFO(GENERAL, "SereneDB is shut down");
  return rc;
}

}  // namespace sdb::app
