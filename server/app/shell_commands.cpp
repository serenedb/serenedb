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

#include "server/app/command.hpp"
#include "server/app/docs/shell_backend.hpp"
#include "server/shell/api.hpp"

namespace sdb::app {
namespace {

int RunShell(int argc, char* argv[]) {
  docs::RegisterShellDocsBackend();
  return duckdb_shell::Run(argc, argv, duckdb_shell::ShellSubcommand::SHELL);
}

int RunPsql(int argc, char* argv[]) {
  docs::RegisterShellDocsBackend();
  return duckdb_shell::Run(argc, argv, duckdb_shell::ShellSubcommand::PSQL);
}

SDB_COMMAND kShell{"shell", &RunShell};
SDB_COMMAND kPsql{"psql", &RunPsql};

}  // namespace
}  // namespace sdb::app
