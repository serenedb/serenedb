#pragma once

#include <cstdint>
#include <string>

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"

namespace duckdb_shell {

// Selects which subcommand the shell is rendering for. SHELL is a
// superset of upstream DuckDB's standalone shell -- adds psql-style
// flag spellings (--no-align, -x/--expanded, -P/--pset, etc.) but
// no auto-connect. PSQL adds the connection options, auto-ATTACH
// against a pg-wire endpoint and psql's table output on top of
// everything SHELL has.
enum class ShellSubcommand : uint8_t {
	SHELL, // `serenedb shell`
	PSQL,  // `serenedb psql`
};

struct ShellEngine {
	duckdb::shared_ptr<duckdb::DatabaseInstance> (*open)(const std::string &path, bool read_only);
	void (*close)();
	std::string name = "duckdb";
	void (*render_text)(duckdb::ClientContext &context, duckdb::DataChunk &input, duckdb::DataChunk &output);
};

// Public entry point. Parses argv, opens the database, runs init / -cmd /
// -c / -f options, then drives the REPL or exits. `subcommand` selects
// the help layout and (for PSQL) turns on the auto-ATTACH wiring after
// option parsing. argv is read but never modified, so callers may pass
// the unmodified main() argv directly.
int Run(int argc, char **argv, ShellSubcommand subcommand, ShellEngine engine);

} // namespace duckdb_shell
