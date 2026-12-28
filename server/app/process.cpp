////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "app/process.hpp"

#include <absl/flags/internal/private_handle_accessor.h>
#include <absl/flags/parse.h>
#include <absl/flags/reflection.h>
#include <absl/flags/usage.h>
#include <absl/flags/usage_config.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/time/clock.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/runtime/async_runtime.hpp>
#include <iresearch/utils/log.hpp>
#include <string>
#include <tuple>

#include "server/utils/build_info.hpp"
#include "server/utils/lifecycle.hpp"

namespace sdb::app {

void ParseOptions(int argc, char* argv[]) {
  absl::FlagsUsageConfig usage_config;
  const std::string_view path{argv[0]};
  usage_config.version_string =
    [program = std::string{path.substr(path.rfind('/') + 1)}] {
      return absl::StrCat(build::VersionLine(program), "\n");
    };
  usage_config.contains_help_flags = [](std::string_view file) {
    return file.find("third_party/") == std::string_view::npos;
  };
  usage_config.contains_helpshort_flags = usage_config.contains_help_flags;
  usage_config.contains_helppackage_flags = usage_config.contains_help_flags;
  usage_config.normalize_filename = [](std::string_view file) -> std::string {
    struct CategoryRule {
      std::string_view file_suffix;
      std::string_view category;
    };
    static constexpr CategoryRule kRules[] = {
      {"server/storage/storage.cpp", "server"},
      {"server/app/server.cpp", "server"},
      {"server/network/server.cpp", "server"},
      {"server/network/listen_protocol.cpp", "server"},
      {"server/network/pg/listen.cpp", "server"},
      {"server/network/http/listen.cpp", "server"},
      {"server/query/server_engine.cpp", "server"},
      {"iresearch/runtime/async_runtime.cpp", "server"},
      {"iresearch/utils/log_flags.cpp", "log"},
    };
    for (const auto& [suffix, category] : kRules) {
      if (file.ends_with(suffix)) {
        return std::string{category};
      }
    }
    constexpr std::string_view kMarker = "/serenedb/";
    if (auto pos = file.rfind(kMarker); pos != std::string_view::npos) {
      return std::string{file.substr(pos + kMarker.size())};
    }
    return std::string{file};
  };
  absl::SetFlagsUsageConfig(usage_config);
  absl::SetProgramUsageMessage(
    "serened -- SereneDB pg-wire server\n\n"
    "Usage:\n"
    "  serened <server-dir> [--flag=value ...]\n"
    "  serenedb server <server-dir> [--flag=value ...]\n"
    "  serenedb shell [shell args ...]\n"
    "  serenedb psql  [psql args ...]\n\n"
    "Flag sources (absl built-in, full definitions under --helpfull):\n"
    "  --flagfile=path1,path2     Read flags from one or more files (one\n"
    "                             '--flag=value' per line, '#' comments OK).\n"
    "  --fromenv=name1,name2      Read each listed flag from FLAGS_<name>;\n"
    "                             missing env vars are an error.\n"
    "  --tryfromenv=name1,name2   Same as --fromenv but silently skip\n"
    "                             flags whose env var is unset.\n"
    "  --undefok=name1,name2      Tolerate '--name1=...' even when no flag\n"
    "                             with that name exists (useful for shared\n"
    "                             flagfiles across binaries).\n\n"
    "Help variants:\n"
    "  --help                     This filtered banner.\n"
    "  --helpfull                 Every absl-managed flag.\n"
    "  --help=<substring>         Flags whose name or description matches.\n"
    "  --helpshort                Project-defined flags only (no absl/gtest).\n"
    "  --helppackage              Flags grouped by source-tree location.\n"
    "  --version                  Print the build banner and exit.");

  auto positionals = absl::ParseCommandLine(argc, argv);
  if (positionals.size() == 2) {
    std::string error;
    absl::flags_internal::PrivateHandleAccessor::ParseFrom(
      *absl::FindCommandLineFlag("server_directory"), positionals[1],
      absl::flags_internal::SET_FLAGS_VALUE, absl::flags_internal::kCommandLine,
      error);
  } else if (positionals.size() > 2) {
    // Runs before the DuckDB-backed log is up (SDB_* would crash), so report
    // this CLI usage error straight to stderr, like absl's own flag errors.
    std::fputs("serened: expected at most one positional server-dir arg\n",
               stderr);
    irs::FatalErrorExit();
  }
#ifdef SDB_FAULT_INJECTION
  if (const char* faults = std::getenv("SDB_FAULTS")) {
    for (const auto name : absl::StrSplit(faults, ',', absl::SkipEmpty())) {
      std::ignore = duckdb::FaultPoints::Arm(name);
    }
  }
#endif
}

void WaitForShutdown() {
  lifecycle::WaitForShutdown();
  SDB_INFO(GENERAL, "received shutdown signal, beginning shut down sequence");
#ifdef SDB_FAULT_INJECTION
  SDB_PARK_ONCE_ON_FAILURE("hold_shutdown");
  SDB_IF_FAILURE("handover_at_stop") { lifecycle::BeginHandover(); }
  SDB_IF_FAILURE("io_handler_outlives_sessions") {
    irs::AsyncRuntime::Get().Delay(std::chrono::hours{1}).DetachInline([] {
      absl::SleepFor(absl::Seconds(1));
      std::ignore = irs::Runtime::Get().Scheduler().NumberOfThreads();
    });
  }
  duckdb::FaultPoints::Clear();
#endif
}

}  // namespace sdb::app
