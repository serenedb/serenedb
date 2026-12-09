#include "iresearch/shell/shell_state.hpp"
#include "iresearch/shell/shell_highlight.hpp"
#include "iresearch/shell/linenoise/terminal.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>

namespace duckdb_shell {

// FIXME: should be moved out of a define
#define SEP_Unit   "\x1F"
#define SEP_Record "\x1E"

//! An output mode on the command line is a deliberate choice of format: it switches detected agent mode off (see
//! DetectAgentMode). Runs in the first pass, before the mode itself is applied
MetadataResult MarkOutputModeFlag(ShellState &state, const vector<string> &args) {
	state.output_mode_flag = true;
	return MetadataResult::SUCCESS;
}

template <size_t N>
struct OutputModeName {
	constexpr OutputModeName(const char (&name)[N]) {
		std::copy_n(name, N, text);
	}
	char text[N];
};

template <OutputModeName NAME>
MetadataResult ToggleOutputMode(ShellState &state, const vector<string> &args) {
	state.cMode = state.mode = ShellState::FindOutputMode(NAME.text)->mode;
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleASCIIMode(ShellState &state, const vector<string> &args) {
	state.cMode = state.mode = RenderMode::ASCII;
	state.colSeparator = SEP_Unit;
	state.rowSeparator = SEP_Record;
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleCSVMode(ShellState &state, const vector<string> &args) {
	state.cMode = state.mode = RenderMode::CSV;
	state.colSeparator = ",";
	return MetadataResult::SUCCESS;
}

MetadataResult EnableBail(ShellState &state, const vector<string> &args) {
	state.bail = BailOnError::BAIL_ON_ERROR;
	return MetadataResult::SUCCESS;
}

MetadataResult EnableBatch(ShellState &state, const vector<string> &args) {
	state.stdin_is_interactive = false;
	return MetadataResult::SUCCESS;
}

MetadataResult DisableBatch(ShellState &state, const vector<string> &args) {
	state.stdin_is_interactive = true;
	return MetadataResult::SUCCESS;
}

template <OptionType AGENT_MODE>
MetadataResult SetAgentMode(ShellState &state, const vector<string> &args) {
	state.agent_mode = AGENT_MODE;
	return MetadataResult::SUCCESS;
}

MetadataResult SetReadOnlyMode(ShellState &state, const vector<string> &args) {
	state.config.options.access_mode = duckdb::AccessMode::READ_ONLY;
	return MetadataResult::SUCCESS;
}

template <bool HEADER>
MetadataResult ToggleHeader(ShellState &state, const vector<string> &args) {
	state.showHeader = HEADER;
	return MetadataResult::SUCCESS;
}

MetadataResult DisableStdin(ShellState &state, const vector<string> &args) {
	state.readStdin = false;
	return MetadataResult::SUCCESS;
}

MetadataResult EnableEcho(ShellState &state, const vector<string> &args) {
	state.ShellSetFlag(ShellFlags::SHFLG_Echo);
	return MetadataResult::SUCCESS;
}

MetadataResult AllowUnredacted(ShellState &state, const vector<string> &args) {
	state.config.SetOptionByName("allow_unredacted_secrets", true);
	return MetadataResult::SUCCESS;
}

MetadataResult AllowUnsigned(ShellState &state, const vector<string> &args) {
	state.config.SetOptionByName("allow_unsigned_extensions", true);
	return MetadataResult::SUCCESS;
}

MetadataResult ShowVersionAndExit(ShellState &state, const vector<string> &args) {
	printf("SereneDB %s\n", SERENEDB_SHELL_VERSION);
	return MetadataResult::EXIT;
}

MetadataResult SetPsqlHost(ShellState &state, const vector<string> &args) {
	state.psql_host = args[1];
	return MetadataResult::SUCCESS;
}

MetadataResult SetPsqlPort(ShellState &state, const vector<string> &args) {
	state.psql_port = args[1];
	return MetadataResult::SUCCESS;
}

MetadataResult SetPsqlDbname(ShellState &state, const vector<string> &args) {
	state.psql_dbname = args[1];
	return MetadataResult::SUCCESS;
}

MetadataResult SetPsqlUser(ShellState &state, const vector<string> &args) {
	state.psql_user = args[1];
	return MetadataResult::SUCCESS;
}

MetadataResult PsqlPasswordNoOp(ShellState &state, const vector<string> &args) {
	return MetadataResult::SUCCESS;
}

MetadataResult PsqlTuplesOnly(ShellState &state, const vector<string> &args) {
	state.SetPrintOption("tuples_only", "on", true, "-t");
	return MetadataResult::SUCCESS;
}

MetadataResult PsqlNoAlign(ShellState &state, const vector<string> &args) {
	state.SetPrintOption("format", "unaligned", true, "-A");
	return MetadataResult::SUCCESS;
}

MetadataResult PsqlExpandedOutput(ShellState &state, const vector<string> &args) {
	state.SetPrintOption("expanded", "on", true, "-x");
	return MetadataResult::SUCCESS;
}

MetadataResult PsqlCsvOutput(ShellState &state, const vector<string> &args) {
	state.SetPrintOption("format", "csv", true, "--csv");
	return MetadataResult::SUCCESS;
}

// psql -o FILE / --output=FILE: send query output to FILE. Same effect
// as ".output FILE" but runs as a pre-init option.
MetadataResult PsqlOutputFile(ShellState &state, const vector<string> &args) {
	string cmd = ".output " + args[1];
	auto rc = state.DoMetaCommand(cmd);
	if (rc != 0) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

// psql -l / --list: list available databases and exit. The shell's
// post-init phase honours MetadataResult::EXIT, so queue it there.
MetadataResult PsqlListDatabases(ShellState &state, const vector<string> &args) {
	state.readStdin = false;
	auto rc = state.RunInitialCommand("SHOW DATABASES;", /*bail=*/true);
	if (rc != 0) {
		ShellState::Exit(rc);
		return MetadataResult::EXIT;
	}
	return MetadataResult::EXIT;
}

MetadataResult PrintHelpAndExit(ShellState &state, const vector<string> &args) {
	state.PrintUsage();
	return MetadataResult::EXIT;
}

// psql -q / --quiet: suppress the startup banner and the messages of the
// backslash commands (\x, \pset, \timing, ...).
MetadataResult PsqlQuiet(ShellState &state, const vector<string> &args) {
	state.startup_text = StartupText::NONE;
	state.quiet = true;
	return MetadataResult::SUCCESS;
}

// psql -n / --no-readline: switch the line editor to the dumb fallback.
MetadataResult PsqlNoReadline(ShellState &state, const vector<string> &args) {
	state.rl_version = ReadLineVersion::FALLBACK;
	return MetadataResult::SUCCESS;
}

// psql -z / --field-separator-zero: column separator = single NUL byte.
MetadataResult PsqlFieldSepZero(ShellState &state, const vector<string> &args) {
	state.colSeparator = string(1, '\0');
	return MarkOutputModeFlag(state, args);
}

// psql -0 / --record-separator-zero: row separator = single NUL byte.
MetadataResult PsqlRecordSepZero(ShellState &state, const vector<string> &args) {
	state.rowSeparator = string(1, '\0');
	return MarkOutputModeFlag(state, args);
}

// psql -1 / --single-transaction: when a -c/-f is queued, the shell
// wraps the whole batch in BEGIN/COMMIT (done in the main loop after
// parsing, not here).
MetadataResult PsqlSingleTransaction(ShellState &state, const vector<string> &args) {
	state.psql_single_transaction = true;
	return MetadataResult::SUCCESS;
}

// psql flags that have no clean serened equivalent (-E echo-hidden,
// -L log-file, -s single-step, -S single-line, -T table-attr).
// Accepted so psql-shaped scripts don't fail at argv parsing; behaviour
// is documented in the per-entry description.
MetadataResult PsqlAcceptIgnore(ShellState &state, const vector<string> &args) {
	return MetadataResult::SUCCESS;
}

MetadataResult PsqlPset(ShellState &state, const vector<string> &args) {
	MarkOutputModeFlag(state, args);
	auto &setting = args[1];
	auto separator = setting.find('=');
	if (separator == string::npos) {
		state.SetPrintOption(setting, nullptr, true, "Warning: --pset");
		return MetadataResult::SUCCESS;
	}
	auto value = setting.substr(separator + 1);
	state.SetPrintOption(setting.substr(0, separator), value.c_str(), true, "Warning: --pset");
	return MetadataResult::SUCCESS;
}

MetadataResult PsqlHelpCommands(ShellState &state, const vector<string> &args) {
	state.PrintBackslashHelp();
	return MetadataResult::EXIT;
}

// psql --help=interactive: list dot-commands and exit.
MetadataResult PsqlHelpInteractive(ShellState &state, const vector<string> &args) {
	state.DoMetaCommand(".help");
	return MetadataResult::EXIT;
}

// psql --help=interactive-all: list all dot-commands (verbose) and exit.
MetadataResult PsqlHelpInteractiveAll(ShellState &state, const vector<string> &args) {
	state.DoMetaCommand(".help --all");
	return MetadataResult::EXIT;
}

MetadataResult LaunchUI(ShellState &state, const vector<string> &args) {
	// run the UI command
	auto rc = state.RunInitialCommand((char *)state.ui_command.c_str(), true);
	if (rc != 0) {
		ShellState::Exit(rc);
		return MetadataResult::EXIT;
	}
	return MetadataResult::SUCCESS;
}

bool ShellState::ExpandCommandParameters(const string &command, string &result) {
	result.clear();
	bool in_string_literal = false;
	for (idx_t pos = 0; pos < command.size(); pos++) {
		if (command[pos] != '{') {
			if (command[pos] == '\'') {
				in_string_literal = !in_string_literal;
			}
			result += command[pos];
			continue;
		}
		auto close_pos = command.find('}', pos);
		if (close_pos == string::npos) {
			// no closing bracket - emit the remainder of the command verbatim
			result += command.substr(pos);
			break;
		}
		auto placeholder = command.substr(pos + 1, close_pos - pos - 1);
		pos = close_pos;

		// placeholders have the form {parameter} or {parameter|default_value}
		auto separator = placeholder.find('|');
		auto parameter = placeholder.substr(0, separator);
		auto entry = command_parameters.find(parameter);
		if (entry != command_parameters.end()) {
			result += in_string_literal ? StringUtil::Replace(entry->second, "'", "''") : entry->second;
			continue;
		}
		if (separator == string::npos) {
			// no value provided and no default value specified
			PrintDatabaseError(
			    StringUtil::Format("Invalid Command Error: no value provided for parameter '%s' in command \"%s\"\n"
			                       "Provide a value using '-%s VALUE', or specify a default value using '{%s|default}'",
			                       parameter, command, parameter, parameter));
			return false;
		}
		result += placeholder.substr(separator + 1);
	}
	return true;
}

//! Expand and run one of the configurable commands (e.g. the serve/connect command)
static MetadataResult RunConfiguredCommand(ShellState &state, const string &command) {
	string expanded_command;
	if (!state.ExpandCommandParameters(command, expanded_command)) {
		ShellState::Exit(1);
		return MetadataResult::EXIT;
	}
	auto rc = state.RunInitialCommand(expanded_command.c_str(), true);
	if (rc != 0) {
		ShellState::Exit(rc);
		return MetadataResult::EXIT;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult LaunchServer(ShellState &state, const vector<string> &args) {
	return RunConfiguredCommand(state, state.serve_command);
}

//! The only database type `-serve` can serve
static constexpr const char *SERVE_TYPE = "quack";

//! Split the `TYPE[:SECRET]` argument shared by `-serve` and `-connect`
static bool ParseConnectionTarget(ShellState &state, const char *option, const string &argument, string &type,
                                  string &secret) {
	auto separator = argument.find(':');
	type = argument.substr(0, separator);
	secret = separator == string::npos ? string() : argument.substr(separator + 1);
	if (type.empty() || (separator != string::npos && secret.empty())) {
		state.PrintF(PrintOutput::STDERR, "%s: Error: invalid argument (%s) for '-%s': expected TYPE[:SECRET]\n",
		             state.program_name, argument.c_str(), option);
		return false;
	}
	return true;
}

static string QuoteSecretName(const string &secret) {
	return StringUtil::Replace(secret, "'", "''");
}

//! Runs while the command line is still being parsed, so that the database argument can be rejected
//! before the database is opened
MetadataResult MarkClientMode(ShellState &state, const vector<string> &args) {
	// the shell is a client for the remainder of the session - Ctrl-D exits instead of disconnecting
	state.started_as_client = true;
	if (args.size() <= 1) {
		return MetadataResult::SUCCESS;
	}
	string type, secret;
	if (!ParseConnectionTarget(state, "connect", args[1], type, secret)) {
		ShellState::Exit(1);
		return MetadataResult::EXIT;
	}
	state.command_parameters["type"] = type;
	if (!secret.empty()) {
		state.command_parameters["connect_secret"] = StringUtil::Format(" (SECRET '%s')", QuoteSecretName(secret));
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetServeTarget(ShellState &state, const vector<string> &args) {
	if (args.size() <= 1) {
		return MetadataResult::SUCCESS;
	}
	string type, secret;
	if (!ParseConnectionTarget(state, "serve", args[1], type, secret)) {
		ShellState::Exit(1);
		return MetadataResult::EXIT;
	}
	if (!StringUtil::CIEquals(type, SERVE_TYPE)) {
		state.PrintF(PrintOutput::STDERR,
		             "%s: Error: cannot serve a database of type '%s' - only '%s' is supported by '-serve'\n",
		             state.program_name, type.c_str(), SERVE_TYPE);
		ShellState::Exit(1);
		return MetadataResult::EXIT;
	}
	if (!secret.empty()) {
		state.command_parameters["serve_secret"] = StringUtil::Format(", secret='%s'", QuoteSecretName(secret));
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ConnectToServer(ShellState &state, const vector<string> &args) {
	return RunConfiguredCommand(state, state.connect_command);
}

MetadataResult SetNewlineSeparator(ShellState &state, const vector<string> &args) {
	// run the UI command
	state.rowSeparator = args[1];
	return MetadataResult::SUCCESS;
}

MetadataResult SetStorageVersion(ShellState &state, const vector<string> &args) {
	auto &storage_version = args[1];
	try {
		state.config.options.storage_compatibility = duckdb::StorageCompatibility::FromString(storage_version);
	} catch (std::exception &ex) {
		duckdb::ErrorData error(ex);
		state.PrintF(PrintOutput::STDERR, "%s: Error: unknown argument (%s) for '-storage-version': %s\n",
		             state.program_name, storage_version.c_str(), error.Message().c_str());
		return MetadataResult::EXIT;
	}
	return MetadataResult::SUCCESS;
}

template <HighlightMode mode>
MetadataResult SetColorScheme(ShellState &state, const vector<string> &args) {
	state.highlight_mode = mode;
	ShellHighlight highlight(state);
	highlight.ToggleMode(mode);
	return MetadataResult::SUCCESS;
}

MetadataResult ProcessFile(ShellState &state, const vector<string> &args) {
	state.readStdin = false;
	auto &file = args[1];
	if (!state.ProcessFile(file)) {
		ShellState::Exit(1);
		return MetadataResult::EXIT;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetInitFile(ShellState &state, const vector<string> &args) {
	state.initFile = args[1];
	return MetadataResult::SUCCESS;
}

MetadataResult SkipInit(ShellState &state, const vector<string> &args) {
	state.run_init = false;
	return MetadataResult::SUCCESS;
}

template <bool EXIT>
MetadataResult RunCommand(ShellState &state, const vector<string> &args) {
	if (EXIT) {
		state.readStdin = false;
	}
	// Always bail if -c or -s fail
	bool bail = true;
	if (state.bail != BailOnError::AUTOMATIC) {
		bail = state.bail == BailOnError::BAIL_ON_ERROR;
	}
	auto &cmd = args[1];
	auto rc = state.RunInitialCommand(cmd.c_str(), bail);
	if (rc != 0) {
		ShellState::Exit(rc);
		return MetadataResult::EXIT;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult RunManual(ShellState &state, const vector<string> &args) {
	// show the manual page and exit; unlike -c we keep interactive detection so the output stays colored
	state.readStdin = false;
	if (state.DisplayManual(args) == MetadataResult::FAIL) {
		ShellState::Exit(1);
		return MetadataResult::EXIT;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult FormatStdin(ShellState &state, const vector<string> &args) {
	state.readStdin = false;

	if (duckdb::Terminal::IsAtty()) {
		state.PrintF(PrintOutput::STDERR,
		             "%s: Error: -format requires SQL input on stdin (e.g. echo 'SELECT 1' | duckdb -format)\n",
		             state.program_name);
		return MetadataResult::FAIL;
	}

	// Read all of stdin into a string.
	string sql = state.ReadFileContents(stdin);

	auto result = state.FormatSQL(sql);
	if (result != MetadataResult::SUCCESS) {
		return result;
	}

	// Write formatted SQL to stdout, with syntax highlighting if stdout is a terminal.
	state.HighlightSQL(sql);
	state.Print(PrintOutput::STDOUT, sql);
	return MetadataResult::SUCCESS;
}

MetadataResult FormatFile(ShellState &state, const vector<string> &args) {
	state.readStdin = false;
	const string &filename = args[1];

	string sql = state.ReadFileContents(filename);

	auto result = state.FormatSQL(sql);
	if (result != MetadataResult::SUCCESS) {
		return result;
	}
	state.HighlightSQL(sql);
	state.Print(PrintOutput::STDOUT, sql);
	return MetadataResult::SUCCESS;
}

// psql-mode-only options. Looked up before `command_line_options` when
// `state.subcommand == ShellSubcommand::PSQL`. Long-form entries (e.g.
// "host") sit alongside short forms ("h") so both `--host=` and `-h `
// parse identically; the long-form `--foo=value` shorthand is handled
// at the argv loop in RunShell.
static const CommandLineOption psql_options[] = {
    {"h", 1, "HOSTNAME", SetPsqlHost, nullptr, "(psql) server host (default: $PGHOST or 'localhost')"},
    {"host", 1, "HOSTNAME", SetPsqlHost, nullptr, "(psql) server host"},
    {"p", 1, "PORT", SetPsqlPort, nullptr, "(psql) server port (default: $PGPORT or '5432')"},
    {"port", 1, "PORT", SetPsqlPort, nullptr, "(psql) server port"},
    {"d", 1, "DBNAME", SetPsqlDbname, nullptr, "(psql) database name (default: $PGDATABASE or USERNAME)"},
    {"dbname", 1, "DBNAME", SetPsqlDbname, nullptr, "(psql) database name"},
    {"U", 1, "USERNAME", SetPsqlUser, nullptr, "(psql) user name (default: $PGUSER, $USER, or 'postgres')"},
    {"username", 1, "USERNAME", SetPsqlUser, nullptr, "(psql) user name"},
    {"w", 0, "", PsqlPasswordNoOp, nullptr,
     "(psql) accepted, ignored (the password comes from PGPASSWORD or ~/.pgpass)"},
    {"no-password", 0, "", PsqlPasswordNoOp, nullptr, "(psql) accepted, ignored"},
    {"W", 0, "", PsqlPasswordNoOp, nullptr,
     "(psql) accepted, ignored (the password comes from PGPASSWORD or ~/.pgpass)"},
    {"password", 0, "", PsqlPasswordNoOp, nullptr, "(psql) accepted, ignored"},
    // Help / version: psql spells them -? and -V.
    {"?", 0, "", EnableBatch, PrintHelpAndExit, "(psql) show help message"},
    {"help", 0, "", EnableBatch, PrintHelpAndExit, "(psql) show help message"},
    {"V", 0, "", nullptr, ShowVersionAndExit, "(psql) show SereneDB version"},
    {"version", 0, "", nullptr, ShowVersionAndExit, "(psql) show SereneDB version"},
    // Long-form aliases for shell options that already exist short-form.
    {"command", 1, "COMMAND", EnableBatch, RunCommand<true>, "(psql) run COMMAND and exit"},
    {"file", 1, "FILENAME", EnableBatch, ProcessFile, "(psql) read/process named file and exit"},
    // Echo flags: both -a and -e map to the same shell-level toggle.
    {"a", 0, "", nullptr, EnableEcho, "(psql) echo all input from script"},
    {"echo-all", 0, "", nullptr, EnableEcho, "(psql) echo all input from script"},
    {"e", 0, "", nullptr, EnableEcho, "(psql) echo commands sent to server"},
    {"echo-queries", 0, "", nullptr, EnableEcho, "(psql) echo commands sent to server"},
    // Output format.
    {"A", 0, "", MarkOutputModeFlag, PsqlNoAlign, "(psql) unaligned table output mode"},
    {"no-align", 0, "", MarkOutputModeFlag, PsqlNoAlign, "(psql) unaligned table output mode"},
    {"csv", 0, "", MarkOutputModeFlag, PsqlCsvOutput, "(psql) CSV output mode"},
    {"H", 0, "", MarkOutputModeFlag, ToggleOutputMode<"html">, "(psql) HTML output mode"},
    {"html", 0, "", MarkOutputModeFlag, ToggleOutputMode<"html">, "(psql) HTML output mode"},
    {"t", 0, "", MarkOutputModeFlag, PsqlTuplesOnly, "(psql) print rows only (no column headers)"},
    {"tuples-only", 0, "", MarkOutputModeFlag, PsqlTuplesOnly, "(psql) print rows only (no column headers)"},
    {"x", 0, "", MarkOutputModeFlag, PsqlExpandedOutput, "(psql) expanded table output"},
    {"expanded", 0, "", MarkOutputModeFlag, PsqlExpandedOutput, "(psql) expanded table output"},
    {"F", 1, "STRING", MarkOutputModeFlag, ShellState::SetSeparator, "(psql) field separator for unaligned output"},
    {"field-separator", 1, "STRING", MarkOutputModeFlag, ShellState::SetSeparator,
     "(psql) field separator for unaligned output"},
    {"R", 1, "STRING", MarkOutputModeFlag, SetNewlineSeparator, "(psql) record separator for unaligned output"},
    {"record-separator", 1, "STRING", MarkOutputModeFlag, SetNewlineSeparator,
     "(psql) record separator for unaligned output"},
    {"o", 1, "FILENAME", nullptr, PsqlOutputFile, "(psql) send query results to FILE"},
    {"output", 1, "FILENAME", nullptr, PsqlOutputFile, "(psql) send query results to FILE"},
    {"X", 0, "", SkipInit, nullptr, "(psql) do not read startup file ({RC})"},
    {"no-psqlrc", 0, "", SkipInit, nullptr, "(psql) do not read startup file ({RC})"},
    {"l", 0, "", EnableBatch, PsqlListDatabases, "(psql) list available databases, then exit"},
    {"list", 0, "", EnableBatch, PsqlListDatabases, "(psql) list available databases, then exit"},
    {"1", 0, "", PsqlSingleTransaction, nullptr, "(psql) execute as a single transaction (if non-interactive)"},
    {"single-transaction", 0, "", PsqlSingleTransaction, nullptr,
     "(psql) execute as a single transaction (if non-interactive)"},
    {"q", 0, "", PsqlQuiet, nullptr, "(psql) run quietly (suppress startup messages)"},
    {"quiet", 0, "", PsqlQuiet, nullptr, "(psql) run quietly (suppress startup messages)"},
    {"n", 0, "", PsqlNoReadline, nullptr, "(psql) disable enhanced command line editing (readline)"},
    {"no-readline", 0, "", PsqlNoReadline, nullptr, "(psql) disable enhanced command line editing (readline)"},
    // psql -b echoes failed commands only; we don't gate echo on success
    // so this maps onto plain echo (also enabled by -e/-a).
    {"b", 0, "", nullptr, EnableEcho, "(psql) echo failed commands"},
    {"echo-errors", 0, "", nullptr, EnableEcho, "(psql) echo failed commands"},
    {"z", 0, "", PsqlFieldSepZero, nullptr, "(psql) set field separator for unaligned output to zero byte"},
    {"field-separator-zero", 0, "", PsqlFieldSepZero, nullptr,
     "(psql) set field separator for unaligned output to zero byte"},
    {"0", 0, "", PsqlRecordSepZero, nullptr, "(psql) set record separator for unaligned output to zero byte"},
    {"record-separator-zero", 0, "", PsqlRecordSepZero, nullptr,
     "(psql) set record separator for unaligned output to zero byte"},
    // Accepted-and-ignored for psql-script compatibility: there is no
    // serened equivalent for these knobs yet.
    {"E", 0, "", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (display of internal queries not supported)"},
    {"echo-hidden", 0, "", PsqlAcceptIgnore, nullptr,
     "(psql) accepted, ignored (display of internal queries not supported)"},
    {"L", 1, "FILENAME", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (session log not supported)"},
    {"log-file", 1, "FILENAME", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (session log not supported)"},
    {"s", 0, "", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (single-step mode not supported)"},
    {"single-step", 0, "", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (single-step mode not supported)"},
    {"S", 0, "", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (single-line mode not supported)"},
    {"single-line", 0, "", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (single-line mode not supported)"},
    // -P / --pset: the options of \pset; an unknown key or value emits a
    // warning to stderr but doesn't error out.
    {"P", 1, "VAR", PsqlPset, nullptr, "(psql) set printing option VAR[=ARG], as \\pset does"},
    {"pset", 1, "VAR", PsqlPset, nullptr, "(psql) set printing option VAR[=ARG], as \\pset does"},
    {"T", 1, "TEXT", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (HTML table attrs not modelled)"},
    {"table-attr", 1, "TEXT", PsqlAcceptIgnore, nullptr, "(psql) accepted, ignored (HTML table attrs not modelled)"},
    // Help targets: psql uses `--help=commands` and `--help=variables`
    // for backslash commands and special variables. We don't have psql
    // variables; `--help=interactive` / `--help=interactive-all` list the
    // dot commands (`.help` / `.help --all`).
    {"help=commands", 0, "", EnableBatch, PsqlHelpCommands, "(psql) list backslash commands, then exit"},
    {"help=interactive", 0, "", EnableBatch, PsqlHelpInteractive, "(psql) list interactive (dot) commands, then exit"},
    {"help=interactive-all", 0, "", EnableBatch, PsqlHelpInteractiveAll,
     "(psql) list all interactive (dot) commands, then exit"},
    {nullptr, 0, nullptr, nullptr, nullptr, nullptr}};

static const CommandLineOption command_line_options[] = {
    {"agent", 0, "", SetAgentMode<OptionType::ON>, nullptr,
     "render output for an AI coding agent (compact markdown tables with a loud row/byte cap and a result hash, "
     "JSON errors, compact plans, cost estimates and progress on stderr). Default: on when an agent's environment "
     "variable is set, stdout is not a terminal and no output mode is given; {ENV}AGENT_MODE=1 / 0 forces it on / off"},
    {"ascii", 0, "", MarkOutputModeFlag, ToggleASCIIMode, "set output mode to 'ascii'"},
    {"bail", 0, "", nullptr, EnableBail, "stop after hitting an error"},
    {"batch", 0, "", EnableBatch, EnableBatch, "force batch I/O"},
    {"box", 0, "", MarkOutputModeFlag, ToggleOutputMode<"box">, "set output mode to 'box'"},
    {"column", 0, "", MarkOutputModeFlag, ToggleOutputMode<"column">, "set output mode to 'column'"},
    {"cmd", 1, "COMMAND", nullptr, RunCommand<false>, "run \"COMMAND\" before reading stdin"},
    {"connect", 0, "[TYPE[:SECRET]]", MarkClientMode, ConnectToServer,
     "connect to a database of the given type, optionally using a named secret. Default: 'quack' "
     "(configurable with .connect_command)",
     true},
    {"csv", 0, "", MarkOutputModeFlag, ToggleCSVMode, "set output mode to 'csv'"},
    {"c", 1, "COMMAND", EnableBatch, RunCommand<true>, "run \"COMMAND\" and exit"},
    {"command", 1, "COMMAND", EnableBatch, RunCommand<true>, "alias for -c"},
    {"dark-mode", 0, "", SetColorScheme<HighlightMode::DARK_MODE>, SetColorScheme<HighlightMode::DARK_MODE>,
     "use dark mode colors"},
    {"echo", 0, "", nullptr, EnableEcho, "print commands before execution"},
    {"f", 1, "FILENAME", EnableBatch, ProcessFile, "read/process named file and exit"},
    {"file", 1, "FILENAME", EnableBatch, ProcessFile, "alias for -f"},
    {"format", 0, "", EnableBatch, FormatStdin, "format SQL from stdin, writing result to stdout"},
    {"format-file", 1, "FILENAME", EnableBatch, FormatFile, "format SQL in file, writing result to stdout"},
    {"init", 1, "FILENAME", SetInitFile, nullptr, "read/process named file"},
    {"header", 0, "", nullptr, ToggleHeader<true>, "turn headers on"},
    {"h", 0, "", EnableBatch, PrintHelpAndExit, "show help message"},
    {"help", 0, "", EnableBatch, PrintHelpAndExit, "show help message"},
    {"html", 0, "", MarkOutputModeFlag, ToggleOutputMode<"html">, "set output mode to HTML"},
    {"interactive", 0, "", nullptr, DisableBatch, "force interactive I/O"},
    {"json", 0, "", MarkOutputModeFlag, ToggleOutputMode<"json">, "set output mode to 'json'"},
    {"jsonlines", 0, "", MarkOutputModeFlag, ToggleOutputMode<"jsonlines">, "set output mode to 'jsonlines'"},
    {"light-mode", 0, "", SetColorScheme<HighlightMode::LIGHT_MODE>, SetColorScheme<HighlightMode::LIGHT_MODE>,
     "use light mode colors"},
    {"line", 0, "", MarkOutputModeFlag, ToggleOutputMode<"line">, "set output mode to 'line'"},
    {"list", 0, "", MarkOutputModeFlag, ToggleOutputMode<"list">, "set output mode to 'list'"},
    {"manual", 1, "FUNCTION", nullptr, RunManual, "show the manual page for a SQL function and exit"},
    {"markdown", 0, "", MarkOutputModeFlag, ToggleOutputMode<"markdown">, "set output mode to 'markdown'"},
    {"newline", 1, "SEP", nullptr, SetNewlineSeparator, "set output row separator. Default: '\\n'"},
    {"no-agent", 0, "", SetAgentMode<OptionType::OFF>, nullptr, "never render output for an AI coding agent"},
    {"no-init", 0, "", SkipInit, nullptr, "skip processing the init file"},
    {"no-stdin", 0, "", nullptr, DisableStdin, "exit after processing options instead of reading stdin"},
    {"noheader", 0, "", nullptr, ToggleHeader<false>, "turn headers off"},
    {"nullvalue", 1, "TEXT", nullptr, ShellState::SetNullValue, "set text string for NULL values. Default 'NULL'"},
    {"quote", 0, "", MarkOutputModeFlag, ToggleOutputMode<"quote">, "set output mode to 'quote'"},
    {"readonly", 0, "", SetReadOnlyMode, nullptr, "open the database read-only"},
    {"s", 1, "COMMAND", EnableBatch, RunCommand<true>, "run \"COMMAND\" and exit"},
    {"safe", 0, "", ShellState::EnableSafeMode, nullptr, "enable safe-mode"},
    {"separator", 1, "SEP", nullptr, ShellState::SetSeparator, "set output column separator. Default: '|'"},
    {"serve", 0, "[quack[:SECRET]]", SetServeTarget, LaunchServer,
     "serve this database, optionally using a named secret (configurable with .serve_command)", true},
    {"storage-version", 1, "VER", SetStorageVersion, nullptr,
     "database storage compatibility version to use. Default: 'v0.10.0'"},
    {"table", 0, "", MarkOutputModeFlag, ToggleOutputMode<"table">, "set output mode to 'table'"},
    {"ui", 0, "", nullptr, LaunchUI, "launches a web interface using the ui extension (configurable with .ui_command)"},
    {"unredacted", 0, "", AllowUnredacted, nullptr, "allow printing unredacted secrets"},
    {"unsigned", 0, "", AllowUnsigned, nullptr, "allow loading of unsigned extensions"},
    {"version", 0, "", nullptr, ShowVersionAndExit, "show SereneDB version"},
    {"V", 0, "", nullptr, ShowVersionAndExit, "alias for --version"},
    {nullptr, 0, nullptr, nullptr, nullptr, nullptr}};

static const CommandLineOption *FindInTable(const CommandLineOption *table, const char *name) {
	for (idx_t c = 0; table[c].option; c++) {
		if (StringUtil::Equals(name, table[c].option)) {
			return &table[c];
		}
	}
	return nullptr;
}

// psql connection-related options. Available only in PSQL mode -- in
// SHELL mode they'd be meaningless (no auto-connect) and -h is reserved
// for shell mode's "help" alias.
static bool IsConnectionOption(const char *name) {
	for (const char *conn :
	     {"h", "host", "p", "port", "d", "dbname", "U", "username", "w", "no-password", "W", "password"}) {
		if (StringUtil::Equals(name, conn)) {
			return true;
		}
	}
	return false;
}

static const CommandLineOption *FindOptionPtr(const char *name, ShellSubcommand subcommand) {
	if (subcommand == ShellSubcommand::PSQL) {
		// psql-mode flags ('-h' = host, '-V' = version, '-?' = help) take
		// precedence; fall back to the shell table for shared things.
		if (auto *opt = FindInTable(psql_options, name)) {
			return opt;
		}
		return FindInTable(command_line_options, name);
	}
	// SHELL mode: shell table first (so -h stays help, -list stays
	// "list output mode"); fall back to psql table for psql-style
	// names (-x, --no-align, --tuples-only, -P/--pset, -1, ...). But
	// connection options are masked off -- shell doesn't connect.
	if (auto *opt = FindInTable(command_line_options, name)) {
		return opt;
	}
	if (IsConnectionOption(name)) {
		return nullptr;
	}
	return FindInTable(psql_options, name);
}

// Display convention: single-char names get one dash (`-c`), multi-char
// names get two (`--cmd`). Both forms remain accepted by the parser; this
// only controls how help text and "Did you mean" suggestions are spelled.
static const char *DashPrefix(const char *name) {
	return (name[0] != '\0' && name[1] == '\0') ? "-" : "--";
}

// Subcommand-aware "Run X --help" footer for error messages.
static string HelpHintLine(const ShellState &state) {
	const char *display = (state.subcommand == ShellSubcommand::PSQL) ? "serenedb psql" : "serenedb shell";
	return StringUtil::Format("Run '%s --help' for a list of options.\n", display);
}

optional_ptr<const CommandLineOption> ShellState::FindCommandLineOption(const string &option, const string &raw_arg,
                                                                        string &error_msg) const {
	const CommandLineOption *opt = FindOptionPtr(option.c_str(), subcommand);
	if (!opt) {
		// Legacy alias: underscores map to dashes (e.g. -storage_version).
		auto option_name = StringUtil::Replace(option, "_", "-");
		opt = FindOptionPtr(option_name.c_str(), subcommand);
	}
	if (!opt) {
		// Echo the user-typed form (preserves dash count: `--foo`, `---`, etc).
		const string display_arg = raw_arg.empty() ? string("-") + option : raw_arg;
		error_msg = StringUtil::Format("Unknown Option Error: Unrecognized option '%s'\n", display_arg);
		vector<string> option_names;
		// Both modes see both tables for suggestions. Connection options
		// are hidden in SHELL mode (no auto-connect in shell mode).
		for (idx_t c = 0; psql_options[c].option; c++) {
			if (subcommand != ShellSubcommand::PSQL && IsConnectionOption(psql_options[c].option)) {
				continue;
			}
			option_names.push_back(string(DashPrefix(psql_options[c].option)) + psql_options[c].option);
		}
		for (idx_t c = 0; command_line_options[c].option; c++) {
			option_names.push_back(string(DashPrefix(command_line_options[c].option)) + command_line_options[c].option);
		}
		// Match what the user typed when computing candidate suggestions
		// (so `--foo` looks for similar `--xxx` names, not `-xxx`).
		auto candidates_msg = StringUtil::CandidatesErrorMessage(option_names, display_arg, "Did you mean");
		error_msg += candidates_msg + "\n";
		error_msg += HelpHintLine(*this);
		return nullptr;
	}
	return opt;
}

// Build the displayed program invocation for help/usage output.
static string DisplayProgramName(const ShellState &state) {
	return (state.subcommand == ShellSubcommand::PSQL) ? "serenedb psql" : "serenedb shell";
}

// psql help: column at which descriptions start (matches real psql).
static constexpr idx_t PSQL_DESC_COL = 27;

// Print one psql help line. `lhs_template` is the LHS with placeholder
// values wrapped in `<>` markers, e.g. "  -c, --command=<COMMAND>" or
// "  -?, --help[=<options>]". Text outside markers is rendered as
// KEYWORD (flag name, '=', brackets); text inside markers is rendered as
// STRING_CONSTANT (only the bare placeholder gets the value colour).
// The `<` / `>` markers themselves are stripped from output but counted
// out of the LHS width.
//
// Description text is aligned to PSQL_DESC_COL; embedded '\n' splits
// into continuation lines, all indented to the same column. If the LHS
// is already wider than PSQL_DESC_COL, the description starts on the
// next line (matches psql).
static void PrintPsqlEntry(ShellState &state, ShellHighlight &h, const string &lhs_template, const string &desc) {
	idx_t lhs_len = 0;
	idx_t i = 0;
	while (i < lhs_template.size()) {
		auto lt = lhs_template.find('<', i);
		if (lt == string::npos) {
			string chunk = lhs_template.substr(i);
			h.PrintText(chunk, PrintOutput::STDOUT, HighlightElementType::KEYWORD);
			lhs_len += chunk.size();
			break;
		}
		if (lt > i) {
			string chunk = lhs_template.substr(i, lt - i);
			h.PrintText(chunk, PrintOutput::STDOUT, HighlightElementType::KEYWORD);
			lhs_len += chunk.size();
		}
		auto gt = lhs_template.find('>', lt + 1);
		if (gt == string::npos) {
			// no closing '>' -- treat rest as keyword (defensive)
			string chunk = lhs_template.substr(lt);
			h.PrintText(chunk, PrintOutput::STDOUT, HighlightElementType::KEYWORD);
			lhs_len += chunk.size();
			break;
		}
		string value = lhs_template.substr(lt + 1, gt - lt - 1);
		h.PrintText(value, PrintOutput::STDOUT, HighlightElementType::STRING_CONSTANT);
		lhs_len += value.size();
		i = gt + 1;
	}

	auto lines = StringUtil::Split(state.FormatHelpText(desc), '\n');
	const string indent(PSQL_DESC_COL, ' ');
	for (idx_t row = 0; row < lines.size(); row++) {
		if (row == 0) {
			if (lhs_len >= PSQL_DESC_COL) {
				state.PrintF("\n%s", indent.c_str());
			} else {
				state.PrintF("%s", string(PSQL_DESC_COL - lhs_len, ' ').c_str());
			}
		} else {
			state.PrintF("%s", indent.c_str());
		}
		state.PrintF("%s\n", lines[row].c_str());
	}
}

static void PrintPsqlSectionHeader(ShellHighlight &h, const char *name) {
	h.PrintText(absl::StrCat(name, "\n"), PrintOutput::STDOUT, PrintColor::STANDARD, PrintIntensity::BOLD);
}

// Entries used by BOTH shell and psql help, in section order. Differences
// between modes (e.g. `-s`, `-l`) are handled by separate per-mode entries.
static void PrintInputOutputSection(ShellState &state, ShellHighlight &h, ShellSubcommand mode) {
	auto entry = [&](const string &lhs, const string &desc) {
		PrintPsqlEntry(state, h, lhs, desc);
	};
	PrintPsqlSectionHeader(h, "Input and output options:");
	entry("  -a, --echo-all", "echo all input from script");
	entry("  -b, --echo-errors", "echo failed commands");
	entry("  -e, --echo-queries", "echo commands sent to server");
	entry("  -E, --echo-hidden", "(psql) accepted, ignored (no equivalent)");
	entry("  -L, --log-file=<FILENAME>", "(psql) accepted, ignored (session log not supported)");
	entry("  -n, --no-readline", "disable enhanced command line editing (readline)");
	entry("  -o, --output=<FILENAME>", "send query results to file (or |pipe)");
	entry("  -q, --quiet", "run quietly (no messages, only query output)");
	if (mode == ShellSubcommand::PSQL) {
		entry("  -s, --single-step", "(psql) accepted, ignored (single-step mode not supported)");
	} else {
		// In SHELL mode -s resolves to the shell's RunCommand<true> (alias of -c).
		entry("  -s <COMMAND>", "alias for -c (run COMMAND and exit)");
	}
	entry("  -S, --single-line", "(psql) accepted, ignored (single-line mode not supported)");
	entry("      --interactive", "force interactive I/O");
	entry("      --batch", "force batch I/O");
	entry("      --no-stdin", "exit after processing options (don't read stdin)");
	state.PrintF("\n");
}

static void PrintOutputFormatSection(ShellState &state, ShellHighlight &h) {
	auto entry = [&](const string &lhs, const string &desc) {
		PrintPsqlEntry(state, h, lhs, desc);
	};
	PrintPsqlSectionHeader(h, "Output format options:");
	entry("  -A, --no-align", "unaligned table output mode");
	entry("      --csv", "CSV (Comma-Separated Values) table output mode");
	entry("  -F, --field-separator=<STRING>", "field separator for unaligned output (default: \"|\")");
	entry("      --separator=<SEP>", "alias for --field-separator");
	entry("  -H, --html", "HTML table output mode");
	entry("  -P, --pset=<VAR>[=<ARG>]", "set printing option VAR to ARG (see \\pset)");
	entry("  -R, --record-separator=<STRING>", "record separator for unaligned output (default: newline)");
	entry("      --newline=<SEP>", "alias for --record-separator");
	entry("  -t, --tuples-only / --noheader", "print rows only (no column headers)");
	entry("      --header", "force column headers on");
	entry("  -T, --table-attr=<TEXT>", "(psql) accepted, ignored (HTML attrs not modelled)");
	entry("  -x, --expanded", "turn on expanded table output");
	entry("  -z, --field-separator-zero", "set field separator for unaligned output to zero byte");
	entry("  -0, --record-separator-zero", "set record separator for unaligned output to zero byte");
	entry("      --nullvalue=<TEXT>", "text string for NULL values (default 'NULL',\nempty in psql output)");
	entry("      --<MODE>", "set mode directly. MODE is one of:\nascii, box, column, csv, duckbox, html, json,\n"
	                        "jsonlines, latex, line, list, markdown, quote,\ntable, tabs, tcl, trash");
	state.PrintF("\n");
}

static void PrintDatabaseSection(ShellState &state, ShellHighlight &h) {
	auto entry = [&](const string &lhs, const string &desc) {
		PrintPsqlEntry(state, h, lhs, desc);
	};
	PrintPsqlSectionHeader(h, "Database options:");
	entry("      --readonly", "open the database read-only");
	entry("      --safe", "enable safe-mode");
	entry("      --storage-version=<VER>", "database storage compatibility version (default: 'v0.10.0')");
	entry("      --unsigned", "allow loading of unsigned extensions");
	entry("      --unredacted", "allow printing unredacted secrets");
	entry("      --ui", "launch a web UI via the ui extension");
	state.PrintF("\n");
}

static void PrintShellSections(ShellState &state) {
	ShellHighlight h(state);
	auto entry = [&](const string &lhs, const string &desc) {
		PrintPsqlEntry(state, h, lhs, desc);
	};

	PrintPsqlSectionHeader(h, "General options:");
	entry("  -c, --command=<COMMAND>", "run only single command (SQL or internal) and exit");
	entry("  -f, --file=<FILENAME>", "execute commands from file, then exit");
	entry("      --cmd=<COMMAND>", "run COMMAND before reading stdin (pre-init, does not exit)");
	entry("      --init=<FILENAME>", "pre-init from file (overrides default {RC} lookup)");
	entry("  -X, --no-psqlrc / --no-init", "do not read startup file ({RC})");
	entry("      --bail", "stop after hitting an error");
	entry("  -1 (\"one\"), --single-transaction", "wrap -c/-f batch in BEGIN/COMMIT (if non-interactive)");
	entry("      --format", "format SQL from stdin, writing result to stdout");
	entry("      --format-file=<FILENAME>", "format SQL in file, writing result to stdout");
	entry("  -l", "list attached databases, then exit");
	entry("  -V, --version", "output version information, then exit");
	entry("  -?, --help[=<options>]", "show this help, then exit");
	entry("      --help=commands", "list backslash commands, then exit");
	entry("      --help=interactive", "list interactive (dot) commands, then exit");
	entry("      --help=interactive-all", "list all interactive (dot) commands, then exit");
	state.PrintF("\n");

	PrintInputOutputSection(state, h, ShellSubcommand::SHELL);
	PrintOutputFormatSection(state, h);
	PrintDatabaseSection(state, h);
}

static void PrintPsqlSections(ShellState &state) {
	ShellHighlight h(state);
	auto entry = [&](const string &lhs, const string &desc) {
		PrintPsqlEntry(state, h, lhs, desc);
	};

	PrintPsqlSectionHeader(h, "General options:");
	entry("  -c, --command=<COMMAND>", "run only single command (SQL or internal) and exit");
	entry("  -d, --dbname=<DBNAME>", "database name (default: $PGDATABASE or USERNAME)");
	entry("  -f, --file=<FILENAME>", "execute commands from file, then exit");
	entry("      --cmd=<COMMAND>", "run COMMAND before reading stdin (pre-init, does not exit)");
	entry("      --init=<FILENAME>", "pre-init from file (overrides default {RC} lookup)");
	entry("      --bail", "stop after hitting an error");
	entry("      --format", "format SQL from stdin, writing result to stdout");
	entry("      --format-file=<FILENAME>", "format SQL in file, writing result to stdout");
	entry("  -l, --list", "list available databases, then exit");
	entry("  -V, --version", "output version information, then exit");
	entry("  -X, --no-psqlrc / --no-init", "do not read startup file ({RC})");
	entry("  -1 (\"one\"), --single-transaction", "execute as a single transaction (if non-interactive)");
	entry("  -?, --help[=<options>]", "show this help, then exit");
	entry("      --help=commands", "list backslash commands, then exit");
	entry("      --help=interactive", "list interactive (dot) commands, then exit");
	entry("      --help=interactive-all", "list all interactive (dot) commands, then exit");
	state.PrintF("\n");

	PrintInputOutputSection(state, h, ShellSubcommand::PSQL);
	PrintOutputFormatSection(state, h);
	PrintDatabaseSection(state, h);

	PrintPsqlSectionHeader(h, "Connection options:");
	entry("  -h, --host=<HOSTNAME>",
	      "server host (default: $PGHOST or \"localhost\";\npsql defaults to a Unix socket, serenedb psql to TCP)");
	entry("  -p, --port=<PORT>", "server port (default: $PGPORT or \"5432\")");
	entry("  -U, --username=<USERNAME>", "user name (default: $PGUSER, $USER, or \"postgres\")");
	entry("  -w, --no-password", "accepted, ignored: never prompts, the password\ncomes from PGPASSWORD or ~/.pgpass");
	entry("  -W, --password", "accepted, ignored: never prompts, the password\ncomes from PGPASSWORD or ~/.pgpass");
	state.PrintF("\n");
}

// Per-subcommand "Notes" block printed before the shared footer.
// Highlights what's different from psql / DuckDB shell so users coming
// from either side aren't surprised.
static void PrintNotes(ShellState &state, ShellHighlight &h) {
	PrintPsqlSectionHeader(h, "Notes:");
	if (state.subcommand == ShellSubcommand::PSQL) {
		state.PrintF("  * pg-wire client; auto-connects on startup (host/port/dbname/user\n"
		             "    resolved from flags or PG* env vars). For a local-only shell, use\n"
		             "    `serenedb shell`.\n"
		             "  * Accepts `serenedb shell` flags too -- --cmd, --init, --bail, --format,\n"
		             "    --MODE, the whole Database options section, and more.\n"
		             "  * In this mode: -h is host, -s is single-step (no-op) and --list\n"
		             "    lists databases. All three mean something different in\n"
		             "    `serenedb shell`.\n"
		             "  * Default output is psql's aligned table; `.mode duckbox` (or any\n"
		             "    `--MODE` flag) switches to DuckDB's rendering.\n"
		             "  * Backslash commands: \\? lists them (\\copy, \\pset, \\x, \\o, \\i, ...).\n"
		             "  * Not implemented yet: -v / --set / --variable (psql variables),\n"
		             "    --help=variables, and the catalog backslash commands (\\d, ...).\n");
	} else {
		state.PrintF("  * Local shell -- no auto-connect. For a pg-wire client, use\n"
		             "    `serenedb psql`.\n"
		             "  * Accepts psql-style flags too -- -A, -x, -t, -P, -1, --no-align,\n"
		             "    --expanded, --tuples-only, --pset, --single-transaction, and more.\n"
		             "  * In this mode: -h is help, -s is alias for -c and --list is `list\n"
		             "    output mode`. All three mean something different in `serenedb psql`.\n"
		             "  * Default output is `duckbox` (Unicode + type row); `.mode psql` or\n"
		             "    `--pset format=aligned` switch to psql's tables, any `--MODE` short\n"
		             "    flag to another DuckDB mode.\n"
		             "  * Backslash commands work too: \\? lists them.\n");
	}
	state.PrintF("\n");
}

static void PrintFooter(ShellState &state) {
	state.PrintF("For more information, type \".help\" (for dot-commands) or \".help --all\"\n"
	             "(for the full listing) from within the shell, or consult the SereneDB\n"
	             "documentation.\n"
	             "\n"
	             "Report bugs at <https://github.com/serenedb/serenedb/issues>.\n"
	             "SereneDB home page: <https://serenedb.com>\n");
}

void ShellState::PrintUsage() {
	ShellHighlight highlighter(*this);
	const auto display = DisplayProgramName(*this);

	if (subcommand == ShellSubcommand::PSQL) {
		PrintF("serenedb psql is a PostgreSQL-compatible client for SereneDB.\n\n");
		highlighter.PrintText("Usage:\n  ", PrintOutput::STDOUT, PrintColor::STANDARD, PrintIntensity::BOLD);
		highlighter.PrintText(display, PrintOutput::STDOUT, HighlightElementType::KEYWORD);
		highlighter.PrintText(" [OPTION]... [DBNAME [USERNAME]]\n\n", PrintOutput::STDOUT,
		                      HighlightElementType::STRING_CONSTANT);
		PrintPsqlSections(*this);
		PrintNotes(*this, highlighter);
		PrintFooter(*this);
		ShellState::Exit(0);
	}

	// SHELL mode: local-only superset of upstream DuckDB shell with
	// psql-style flag spellings accepted too. Positional is a duckdb
	// database file (defaults to :memory:); optional second positional
	// is SQL run before the REPL starts.
	PrintF("serenedb shell is the local interactive shell for SereneDB.\n\n");
	highlighter.PrintText("Usage:\n  ", PrintOutput::STDOUT, PrintColor::STANDARD, PrintIntensity::BOLD);
	highlighter.PrintText(display, PrintOutput::STDOUT, HighlightElementType::KEYWORD);
	highlighter.PrintText(" [OPTION]... [FILENAME [SQL]]\n\n", PrintOutput::STDOUT,
	                      HighlightElementType::STRING_CONSTANT);
	PrintF("FILENAME is the path to a DuckDB database file. A new file is created\n"
	       "if it does not exist; omit it (or pass \":memory:\") for an in-memory database.\n"
	       "SQL is an optional command run before the REPL starts.\n\n");
	PrintShellSections(*this);
	PrintNotes(*this, highlighter);
	PrintFooter(*this);
	ShellState::Exit(0);
}

} // namespace duckdb_shell
