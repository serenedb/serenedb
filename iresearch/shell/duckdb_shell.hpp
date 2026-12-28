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

#pragma once

#include <cstdint>

namespace duckdb_shell {

// Selects which subcommand the shell is rendering for. SHELL is a
// superset of upstream DuckDB's standalone shell -- adds psql-style
// flag spellings (--no-align, -x/--expanded, -P/--pset, etc.) but
// no auto-connect. PSQL adds the connection options, auto-ATTACH
// against a pg-wire endpoint and psql's table output on top of
// everything SHELL has.
enum class ShellSubcommand : uint8_t {
  SHELL,  // `serenedb shell`
  PSQL,   // `serenedb psql`
};

// Public entry point. Parses argv, opens the database, runs init / -cmd /
// -c / -f options, then drives the REPL or exits. `subcommand` selects
// the help layout and (for PSQL) turns on the auto-ATTACH wiring after
// option parsing. argv is read but never modified, so callers may pass
// the unmodified main() argv directly.
int Run(int argc, char** argv, ShellSubcommand subcommand);

}  // namespace duckdb_shell
