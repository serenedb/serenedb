#include "iresearch/shell/shell_state.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

#include "iresearch/shell/shell_highlight.hpp"
#include "iresearch/shell/shell_prompt.hpp"
#include "iresearch/shell/shell_progress_bar.hpp"
#include "iresearch/shell/shell_renderer.hpp"

#ifdef HAVE_LINENOISE
#include "iresearch/shell/linenoise/linenoise.h"
#include "iresearch/shell/linenoise/shortcuts.hpp"
#endif

namespace duckdb_shell {

MetadataResult ShowDocumentation(ShellState &state, const std::vector<std::string> &args);

MetadataResult ToggleAbout(ShellState &state, const std::vector<std::string> &args) {
	std::string about_text = "SereneDB is a real-time search and analytics database with Postgres wire protocol support.\n\n"
	                    "Developed and maintained by SereneDB GmbH, "
	                    "available under the Apache License 2.0.\n"
	                    "For more information, visit https://serenedb.com or "
	                    "https://github.com/serenedb/serenedb\n\n";

	state.Print(PrintOutput::STDOUT, absl::StrCat("SereneDB ", SERENEDB_SHELL_VERSION, "\n\n"));
	state.Print(PrintOutput::STDOUT, about_text);
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleBail(ShellState &state, const std::vector<std::string> &args) {
	if (args[1] == "auto") {
		state.bail = BailOnError::AUTOMATIC;
	} else if (state.StringToBool(args[1])) {
		state.bail = BailOnError::BAIL_ON_ERROR;
	} else {
		state.bail = BailOnError::DONT_BAIL_ON_ERROR;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleBinary(ShellState &state, const std::vector<std::string> &args) {
	if (state.StringToBool(args[1])) {
		state.SetBinaryMode();
	} else {
		state.SetTextMode();
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ChangeDirectory(ShellState &state, const std::vector<std::string> &args) {
	if (state.safe_mode) {
		state.Print(PrintOutput::STDERR, ".cd cannot be used in -safe mode\n");
		return MetadataResult::FAIL;
	}
	auto result = state.ChangeDirectory(args[1]);
	return result == SuccessState::SUCCESS ? MetadataResult::SUCCESS : MetadataResult::FAIL;
}

MetadataResult ToggleChanges(ShellState &state, const std::vector<std::string> &args) {
	state.SetOrClearFlag(ShellFlags::SHFLG_CountChanges, args[1]);
	return MetadataResult::SUCCESS;
}

MetadataResult ShowDatabases(ShellState &state, const std::vector<std::string> &args) {
	auto result = state.ShowDatabases();
	return result == SuccessState::SUCCESS ? MetadataResult::SUCCESS : MetadataResult::FAIL;
}

MetadataResult SetSeparator(ShellState &state, const std::vector<std::string> &args, const char *separator_name,
                            char &separator) {
	if (args.size() == 1) {
		state.Print(
		    absl::StrCat("current ", separator_name, " separator: ", std::string_view(&separator, 1), "\n"));
	} else if (args.size() != 2) {
		return MetadataResult::PRINT_USAGE;
	} else if (StringUtil::Equals(args[1], "space")) {
		separator = ' ';
	} else if (StringUtil::Equals(args[1], "none")) {
		separator = '\0';
	} else if (args[1].size() != 1) {
		state.Print(PrintOutput::STDERR,
		            absl::StrCat(".", separator_name, "_sep SEP must be one byte, \"space\" or \"none\"\n"));
		return MetadataResult::FAIL;
	} else {
		separator = args[1][0];
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetDecimalSep(ShellState &state, const std::vector<std::string> &args) {
	return SetSeparator(state, args, "decimal", state.decimal_separator);
}

MetadataResult SetThousandSep(ShellState &state, const std::vector<std::string> &args) {
	return SetSeparator(state, args, "thousand", state.thousand_separator);
}

MetadataResult SetLargeNumberRendering(ShellState &state, const std::vector<std::string> &args) {
	if (StringUtil::Equals(args[1], "all")) {
		state.large_number_rendering = LargeNumberRendering::ALL;
	} else if (StringUtil::Equals(args[1], "footer")) {
		state.large_number_rendering = LargeNumberRendering::FOOTER;
	} else {
		if (state.StringToBool(args[1])) {
			state.large_number_rendering = LargeNumberRendering::DEFAULT;
		} else {
			state.large_number_rendering = LargeNumberRendering::NONE;
		}
	}
	return MetadataResult::SUCCESS;
}

MetadataResult DumpTable(ShellState &state, const std::vector<std::string> &args) {
	std::string zLike;
	bool savedShowHeader = state.showHeader;
	int savedShellFlags = state.shellFlgs;
	state.ShellClearFlag(ShellFlags::SHFLG_Newlines);
	state.ShellClearFlag(ShellFlags::SHFLG_Echo);
	for (idx_t i = 1; i < args.size(); i++) {
		if (args[i][0] == '-') {
			const char *z = args[i].c_str() + 1;
			if (z[0] == '-') {
				z++;
			}
			if (StringUtil::Equals(z, "newlines")) {
				state.ShellSetFlag(ShellFlags::SHFLG_Newlines);
			} else {
				state.Print(PrintOutput::STDERR, absl::StrCat("Unknown option \"", args[i], "\" on \".dump\"\n"));
				return MetadataResult::FAIL;
			}
		} else {
			absl::StrAppend(&zLike, zLike.empty() ? "" : " OR ", "name LIKE ", SQLString::ToString(args[i]),
			                " ESCAPE '\\'");
		}
	}

	state.PrintSQL("BEGIN TRANSACTION;\n");
	state.showHeader = 0;
	state.nErr = 0;
	if (zLike.empty()) {
		zLike = "true";
	}

	// Emit CREATE SCHEMA for non-main schemas first
	auto zSql = absl::StrCat("SELECT DISTINCT table_schema FROM information_schema.tables "
	                         "WHERE table_schema != 'main' AND table_schema NOT LIKE 'pg_%' "
	                         "AND table_schema != 'information_schema' "
	                         "AND table_name IN (SELECT name FROM sqlite_schema WHERE (",
	                         zLike, ") AND type=='table') ORDER BY table_schema");
	auto result = state.conn->Query(zSql);
	for (auto &row : *result) {
		auto schema = row.GetValue<std::string>(0);
		state.PrintSQL(absl::StrCat("CREATE SCHEMA IF NOT EXISTS ", SQLIdentifier::ToString(schema), ";;\n"));
	}

	zSql = absl::StrCat("SELECT name, type, sql FROM sqlite_schema WHERE (", zLike,
	                    ") AND type=='table'  AND sql NOT NULL ORDER BY tbl_name='sqlite_sequence'");
	state.RunSchemaDumpQuery(zSql);
	zSql = absl::StrCat("SELECT sql FROM sqlite_schema WHERE (", zLike,
	                    ") AND sql NOT NULL  AND type IN ('index','trigger','view')");
	state.RunTableDumpQuery(zSql);
	state.PrintSQL(state.nErr ? "ROLLBACK; -- due to errors\n" : "COMMIT;\n");
	state.showHeader = savedShowHeader;
	state.shellFlgs = savedShellFlags;
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleEcho(ShellState &state, const std::vector<std::string> &args) {
	state.SetOrClearFlag(ShellFlags::SHFLG_Echo, args[1]);
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleAutoFormat(ShellState &state, const std::vector<std::string> &args) {
	if (state.StringToBool(args[1])) {
		state.auto_format = AutoFormatMode::AUTO_FORMAT_COMPLETE_STATEMENTS;
	} else {
		state.auto_format = AutoFormatMode::NO_AUTO_FORMAT;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ExitProcess(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() > 2) {
		return MetadataResult::PRINT_USAGE;
	}
	int rc = 0;
	if (args.size() > 1 && (rc = (int)ShellState::StringToInt(args[1])) != 0) {
		// exit immediately if a custom error code is provided
		ShellState::Exit(rc);
	}
	return MetadataResult::EXIT;
}

MetadataResult ToggleHeaders(ShellState &state, const std::vector<std::string> &args) {
	state.showHeader = state.StringToBool(args[1]);
	state.ShellSetFlag(ShellFlags::SHFLG_HeaderSet);
	return MetadataResult::SUCCESS;
}

MetadataResult SetHighlightColors(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() < 3 || args.size() > 4) {
		return MetadataResult::PRINT_USAGE;
	}
	ShellHighlight highlighter(state);
	if (!highlighter.SetColor(args[1].c_str(), args[2].c_str(), args.size() == 3 ? nullptr : args[3].c_str())) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleHighlightErrors(ShellState &state, const std::vector<std::string> &args) {
	state.highlight_errors = state.StringToBool(args[1]) ? OptionType::ON : OptionType::OFF;
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleHighlightMode(ShellState &state, const std::vector<std::string> &args) {
	if (args[1] == "mixed") {
		state.highlight_mode = HighlightMode::MIXED_MODE;
	} else if (args[1] == "dark") {
		state.highlight_mode = HighlightMode::DARK_MODE;
	} else if (args[1] == "light") {
		state.highlight_mode = HighlightMode::LIGHT_MODE;
	} else if (args[1] == "auto") {
		state.highlight_mode = HighlightMode::AUTOMATIC;
	} else {
		return MetadataResult::PRINT_USAGE;
	}
	ShellHighlight highlight(state);
	highlight.ToggleMode(state.highlight_mode);
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleHighlightResult(ShellState &state, const std::vector<std::string> &args) {
	state.highlight_results = state.StringToBool(args[1]) ? OptionType::ON : OptionType::OFF;
	return MetadataResult::SUCCESS;
}

MetadataResult ShowHelp(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() >= 2) {
		if (absl::EqualsIgnoreCase(args[1], "agent")) {
			state.PrintAgentHelp(PrintOutput::STDOUT, false);
			return MetadataResult::SUCCESS;
		}
#ifdef HAVE_LINENOISE
		if (absl::EqualsIgnoreCase(args[1], "shortcuts")) {
			auto shortcuts = duckdb::GetShellShortcuts();
			const char *current_category = nullptr;
			for (auto &entry : shortcuts) {
				if (!current_category || strcmp(current_category, entry.category) != 0) {
					if (current_category) {
						state.Print("\n");
					}
					current_category = entry.category;
					duckdb_shell::ShellHighlight highlighter(state);
					highlighter.PrintText(entry.category, PrintOutput::STDOUT, HighlightElementType::KEYWORD);
					state.Print("\n");
				}
				const std::string_view key_name = entry.key_name;
				state.Print(absl::StrCat("  ", key_name, std::string(24 - std::min<size_t>(24, key_name.size()), ' '),
				                         " ", entry.description, "\n"));
			}
			return MetadataResult::SUCCESS;
		}
#endif
		idx_t n = state.PrintHelp(args[1].c_str());
		if (n == 0) {
			state.Print(absl::StrCat("Nothing matches '", args[1], "'\n"));
		}
	} else {
		state.PrintHelp(0);
	}
	return MetadataResult::SUCCESS;
}

MetadataResult OpenProfileWeb(ShellState &state, const std::vector<std::string> &args) {
	if (state.safe_mode) {
		state.Print(PrintOutput::STDERR, ".web cannot be used in -safe mode\n");
		return MetadataResult::FAIL;
	}
	return OpenProfileInBrowser(state) ? MetadataResult::SUCCESS : MetadataResult::FAIL;
}

MetadataResult RenderLastResult(ShellState &state, const std::vector<std::string> &args) {
	// if the last query produced a profiling tree (e.g. EXPLAIN ANALYZE), show the full expanded query tree
	if (RenderExpandedQueryTree(state)) {
		return MetadataResult::SUCCESS;
	}
	if (state.last_result) {
		auto renderer = state.GetRenderer();
		renderer->RemoveRenderLimits();
		auto res = state.RenderQueryResult(*renderer, *state.last_result);
		if (res == SuccessState::FAILURE) {
			return MetadataResult::FAIL;
		}
	}
	return MetadataResult::SUCCESS;
}

MetadataResult PrintHistory(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() > 2) {
		return MetadataResult::PRINT_USAGE;
	}
	// query the history through the shell_history() table function
	auto result = state.conn->Query("SELECT id, sql FROM shell_history()");
	if (result->HasError()) {
		state.Print(PrintOutput::STDERR, absl::StrCat(state.program_name, ": ", result->GetError(), "\n"));
		return MetadataResult::FAIL;
	}
	idx_t row_count = result->RowCount();
	idx_t start = 0;
	if (args.size() == 2) {
		// .history N - only show the last N entries
		auto limit = static_cast<idx_t>(ShellState::StringToInt(args[1]));
		if (limit < row_count) {
			start = row_count - limit;
		}
	}
	auto rows = result->Collection().GetRows();
	for (idx_t row = start; row < row_count; row++) {
		auto id = rows.GetValue(0, row).GetValue<int64_t>();
		auto sql = rows.GetValue(1, row).GetValue<std::string>();
		state.HighlightSQL(sql);
		// prefix each entry with its index - align any continuation lines (from multi-line
		// statements) underneath the SQL by padding them with spaces to the prefix width
		const std::string prefix = absl::StrCat(absl::Dec(id, absl::kSpacePad5), "  ");
		const auto continuation = absl::StrCat("\n", std::string(prefix.size(), ' '));
		state.Print(absl::StrCat(prefix, absl::StrReplaceAll(sql, {{"\n", continuation}}).c_str(), "\n"));
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleLog(ShellState &state, const std::vector<std::string> &args) {
	if (state.safe_mode) {
		state.Print(PrintOutput::STDERR, ".log cannot be used in -safe mode\n");
		return MetadataResult::FAIL;
	}
	const char *zFile = args[1].c_str();
	state.CloseOutputFile(state.pLog);
	state.pLog = state.OpenOutputFile(zFile, 0);
	return MetadataResult::SUCCESS;
}

MetadataResult SetMaxBytes(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() > 2) {
		return MetadataResult::PRINT_USAGE;
	}
	if (args.size() == 1) {
		state.Print(absl::StrCat("current max bytes: ", state.max_bytes, "\n"));
		return MetadataResult::SUCCESS;
	}
	state.max_bytes = (size_t)ShellState::StringToInt(args[1]);
	return MetadataResult::SUCCESS;
}

MetadataResult SetMaxCellWidth(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() > 2) {
		return MetadataResult::PRINT_USAGE;
	}
	if (args.size() == 1) {
		state.Print(absl::StrCat("current max cell width: ", state.max_cell_width, "\n"));
		return MetadataResult::SUCCESS;
	}
	state.max_cell_width = (size_t)ShellState::StringToInt(args[1]);
	return MetadataResult::SUCCESS;
}

MetadataResult SetMaxRows(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() > 3) {
		return MetadataResult::PRINT_USAGE;
	}
	if (args.size() == 1) {
		state.Print(absl::StrCat("current max rows: ", state.max_rows, "\n"));
		return MetadataResult::SUCCESS;
	}
	state.max_rows = (size_t)ShellState::StringToInt(args[1]);
	if (args.size() > 2) {
		state.max_analyze_rows = (size_t)ShellState::StringToInt(args[2]);
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetMaxWidth(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() > 2) {
		return MetadataResult::PRINT_USAGE;
	}
	if (args.size() == 1) {
		state.Print(absl::StrCat("current max rows: ", state.max_width, "\n"));
	} else {
		state.max_width = (size_t)ShellState::StringToInt(args[1]);
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetColumnRendering(ShellState &state, const std::vector<std::string> &args) {
	state.columns = 1;
	return MetadataResult::SUCCESS;
}

MetadataResult SetRowRendering(ShellState &state, const std::vector<std::string> &args) {
	state.columns = 0;
	return MetadataResult::SUCCESS;
}

MetadataResult ImportData(ShellState &state, const std::vector<std::string> &args) {
	if (!state.ImportData(args)) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult PrintArguments(ShellState &state, const std::vector<std::string> &args) {
	state.Print(absl::StrCat(absl::StrJoin(args.begin() + 1, args.end(), " "), "\n"));
	return MetadataResult::SUCCESS;
}

void ShellState::SetPrompt(char *prompt, const std::string &new_value) {
	strncpy(prompt, new_value.c_str(), MAX_PROMPT_SIZE - 1);
	prompt[MAX_PROMPT_SIZE - 1] = '\0';
}

MetadataResult SetPrompt(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() >= 2) {
		auto new_prompt = std::make_unique<Prompt>();
		new_prompt->ParsePrompt(args[1]);
		state.main_prompt = std::move(new_prompt);
	}
	if (args.size() >= 3) {
		ShellState::SetPrompt(state.continuePrompt, args[2]);
	}
	if (args.size() >= 4) {
		ShellState::SetPrompt(state.continuePromptSelected, args[3]);
	}
	if (args.size() >= 5) {
		ShellState::SetPrompt(state.scrollUpPrompt, args[4]);
	}
	if (args.size() >= 6) {
		ShellState::SetPrompt(state.scrollDownPrompt, args[5]);
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ConfigureProgressBar(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() < 2 || args.size() > 3) {
		return MetadataResult::PRINT_USAGE;
	}
	if (args[1] == "--clear") {
		if (args.size() != 2) {
			return MetadataResult::PRINT_USAGE;
		}
		state.progress_bar->ClearComponents();
	} else if (args[1] == "--add") {
		if (args.size() != 3) {
			return MetadataResult::PRINT_USAGE;
		}
		state.progress_bar->AddComponent(args[2]);
	} else {
		return MetadataResult::PRINT_USAGE;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetOutputMode(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() > 3) {
		return MetadataResult::PRINT_USAGE;
	}
	if (args.size() == 1) {
		state.Print(absl::StrCat("current output mode: ", ShellState::ModeToString(state.mode), "\n"));
	} else {
		if (!state.SetOutputMode(args[1], args.size() > 2 ? args[2].c_str() : nullptr)) {
			return MetadataResult::FAIL;
		}
	}
	return MetadataResult::SUCCESS;
}

MetadataResult QuitProcess(ShellState &, const std::vector<std::string> &args) {
	return MetadataResult::EXIT;
}

MetadataResult SetOutput(ShellState &state, const std::vector<std::string> &args) {
	if (!state.SetOutputFile(args, OutputCommand::OUTPUT)) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetOutputOnce(ShellState &state, const std::vector<std::string> &args) {
	if (!state.SetOutputFile(args, OutputCommand::ONCE)) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult SetOutputExcel(ShellState &state, const std::vector<std::string> &args) {
	if (!state.SetOutputFile(args, OutputCommand::EXCEL)) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ReadFromFile(ShellState &state, const std::vector<std::string> &args) {
	if (!state.ReadFromFile(args[1])) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult DisplaySchemas(ShellState &state, const std::vector<std::string> &args) {
	if (!state.DisplaySchemas(args)) {
		return MetadataResult::FAIL;
	}
	return MetadataResult::SUCCESS;
}

MetadataResult RunShellCommand(ShellState &state, const std::vector<std::string> &args) {
	if (state.safe_mode) {
		state.Print(PrintOutput::STDERR, ".sh/.system cannot be used in -safe mode\n");
		return MetadataResult::FAIL;
	}
	int x;
	if (args.size() < 2) {
		return MetadataResult::PRINT_USAGE;
	}
	const auto zCmd = absl::StrJoin(args.begin() + 1, args.end(), " ", [](std::string *out, const std::string &arg) {
		if (absl::StrContains(arg, ' ')) {
			absl::StrAppend(out, arg);
		} else {
			absl::StrAppend(out, "\"", arg, "\"");
		}
	});
	x = system(zCmd.c_str());
	if (x) {
		state.Print(PrintOutput::STDERR, absl::StrCat("System command returns ", x, "\n"));
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ShowConfiguration(ShellState &state, const std::vector<std::string> &args) {
	state.ShowConfiguration();
	return MetadataResult::SUCCESS;
}

MetadataResult SetStartupText(ShellState &state, const std::vector<std::string> &args) {
	auto prev_display = state.startup_text;
	if (args[1] == "all") {
		state.startup_text = StartupText::ALL;
	} else if (args[1] == "version") {
		state.startup_text = StartupText::VERSION;
	} else if (args[1] == "none") {
		state.startup_text = StartupText::NONE;
	} else {
		return MetadataResult::PRINT_USAGE;
	}
	if (state.displayed_loading_resources_message && prev_display == StartupText::ALL &&
	    state.startup_text != StartupText::ALL) {
		ShellHighlight highlight(state);
		highlight.PrintText(absl::StrCat("WARNING: .startup_text should be on top of your ~/", state.InitFileName(),
		                                 " in order to "
		                                 "prevent the \"Loading resources\" message from being displayed\n"),
		                    PrintOutput::STDERR, HighlightElementType::STARTUP_TEXT);
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ShowVersion(ShellState &state, const std::vector<std::string> &args) {
	state.Print(absl::StrCat("SereneDB ", SERENEDB_SHELL_VERSION, "\n"));
#define CTIMEOPT_VAL_(opt) #opt
#define CTIMEOPT_VAL(opt)  CTIMEOPT_VAL_(opt)
#if defined(__clang__) && defined(__clang_major__)
	state.Print("clang-" CTIMEOPT_VAL(__clang_major__) "." CTIMEOPT_VAL(__clang_minor__) "." CTIMEOPT_VAL(
	    __clang_patchlevel__) "\n");
#elif defined(_MSC_VER)
	state.Print("msvc-" CTIMEOPT_VAL(_MSC_VER) "\n");
#elif defined(__GNUC__) && defined(__VERSION__)
	state.Print("gcc-" __VERSION__ "\n");
#endif
	return MetadataResult::SUCCESS;
}

MetadataResult SetWidths(ShellState &state, const std::vector<std::string> &args) {
	state.colWidth.clear();
	for (idx_t j = 1; j < args.size(); j++) {
		state.colWidth.push_back((int)ShellState::StringToInt(args[j]));
	}
	return MetadataResult::SUCCESS;
}

MetadataResult ShowIndexes(ShellState &state, const std::vector<std::string> &args) {
	return state.DisplayEntries(args, 'i');
}

MetadataResult ShowManual(ShellState &state, const std::vector<std::string> &args) {
	return state.DisplayManual(args);
}

MetadataResult ShowTables(ShellState &state, const std::vector<std::string> &args) {
	return state.DisplayTables(args);
}

static std::string JoinArguments(const std::vector<std::string> &args) {
	return args.empty() ? std::string() : absl::StrJoin(args.begin() + 1, args.end(), " ");
}

MetadataResult SetServeCommand(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() < 2) {
		return MetadataResult::PRINT_USAGE;
	}
	state.serve_command = JoinArguments(args);
	return MetadataResult::SUCCESS;
}

MetadataResult SetConnectCommand(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() < 2) {
		return MetadataResult::PRINT_USAGE;
	}
	state.connect_command = JoinArguments(args);
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleHighlighting(ShellState &state, const std::vector<std::string> &args) {
	ShellHighlight::SetHighlighting(state.StringToBool(args[1]));
	return MetadataResult::SUCCESS;
}

#ifdef HAVE_LINENOISE
MetadataResult ToggleErrorRendering(ShellState &state, const std::vector<std::string> &args) {
	linenoiseSetErrorRendering(state.StringToBool(args[1]));
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleCompletionRendering(ShellState &state, const std::vector<std::string> &args) {
	linenoiseSetCompletionRendering(state.StringToBool(args[1]));
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleMultiLine(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() != 1) {
		return MetadataResult::PRINT_USAGE;
	}
	linenoiseSetMultiLine(true);
	return MetadataResult::SUCCESS;
}

MetadataResult ToggleSingleLine(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() != 1) {
		return MetadataResult::PRINT_USAGE;
	}
	linenoiseSetMultiLine(false);
	return MetadataResult::SUCCESS;
}

MetadataResult TrySetHighlightColor(ShellState &state, const std::string &component, const std::string &code) {
	std::vector<std::string> args;
	args.push_back("highlight_colors");
	args.push_back(component);
	args.push_back(code);
	return SetHighlightColors(state, args);
}

enum class DeprecatedHighlightColors {
	COMMENT,
	CONSTANT,
	KEYWORD,
	ERROR,
	CONT,
	CONT_SEL,
};

template <DeprecatedHighlightColors T>
MetadataResult SetHighlightingColor(ShellState &state, const std::vector<std::string> &args) {
	std::string literal;
	std::string hint;
	switch (T) {
	case DeprecatedHighlightColors::COMMENT:
		literal = "comment";
		hint = literal;
		break;
	case DeprecatedHighlightColors::CONSTANT:
		state.Print(PrintOutput::STDERR,
		            absl::StrCat(".constant has been split into numeric_constant and string_constant, use "
		                         ".highlight_colors numeric_constant ",
		                         args[1], " and .highlight_colors string_constant ", args[1], " instead\n"));
		return MetadataResult::FAIL;
	case DeprecatedHighlightColors::KEYWORD:
		literal = "keyword";
		hint = literal;
		break;
	case DeprecatedHighlightColors::ERROR:
		literal = "error";
		hint = literal;
		break;
	case DeprecatedHighlightColors::CONT:
		literal = "cont";
		hint = "continuation";
		break;
	case DeprecatedHighlightColors::CONT_SEL:
		literal = "cont_sel";
		hint = "continuation_selected";
		break;
	default:
		throw std::runtime_error("eek");
	}
	state.Print(PrintOutput::STDERR,
	            absl::StrCat("WARNING: .", literal, " [COLOR] will be removed in a future release, use .highlight_colors ",
	                         hint, " ", args[1], " instead\n"));
	return TrySetHighlightColor(state, hint, args[1]);
}

#endif

double GetHue(const HighlightColorInfo &input) {
	double r = input.r / 255.0;
	double g = input.g / 255.0;
	double b = input.b / 255.0;

	double max = std::max({r, g, b});
	double min = std::min({r, g, b});
	double delta = max - min;

	if (delta == 0) {
		return 0;
	}
	double hue;
	if (max == r) {
		hue = (g - b) / delta;
	} else if (max == g) {
		hue = 2.0 + (b - r) / delta;
	} else {
		hue = 4.0 + (r - g) / delta;
	}
	hue *= 60.0;
	if (hue < 0) {
		hue += 360;
	}
	return hue;
}

double GetLum(const HighlightColorInfo &input) {
	return sqrt(0.241 * input.r + 0.691 * input.g + 0.068 * input.b);
}

idx_t FindColorGroup(const std::vector<std::vector<std::string>> &groups, const std::string &name) {
	optional_idx group_idx;
	for (idx_t grp_idx = 0; grp_idx < groups.size(); grp_idx++) {
		for (auto &group_name : groups[grp_idx]) {
			if (absl::StrContains(name, group_name)) {
				group_idx = grp_idx;
				break;
			}
		}
	}
	if (!group_idx.IsValid()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Color ", name, " does not have a group"));
	}
	return group_idx.GetIndex();
}

MetadataResult DisplayColors(ShellState &state, const std::vector<std::string> &args) {
	bool bold = false;
	bool underline = false;
	for (idx_t i = 1; i < args.size(); i++) {
		if (args[i] == "bold") {
			bold = true;
		} else if (args[i] == "underline") {
			underline = true;
		} else {
			return MetadataResult::PRINT_USAGE;
		}
	}
	PrintIntensity intensity = PrintIntensity::STANDARD;
	if (bold && underline) {
		intensity = PrintIntensity::BOLD_UNDERLINE;
	} else if (bold) {
		intensity = PrintIntensity::BOLD;
	} else if (underline) {
		intensity = PrintIntensity::UNDERLINE;
	}
	ShellHighlight highlighter(state);
	std::vector<std::reference_wrapper<const HighlightColorInfo>> color_list;
	for (idx_t i = 0; i < static_cast<idx_t>(PrintColor::EXTENDED_COLOR_COUNT); i++) {
		auto color = static_cast<PrintColor>(i);
		color_list.push_back(*ShellHighlight::GetColorInfo(color));
	}
	// group and sort the colors
	// groups color by whether or not their name contains certain words
	// this is the order in which colors are displayed
	std::vector<std::vector<std::string>> color_groups {{"red", "maroon", "coral"},
	                                     {"orange"},
	                                     {"yellow", "gold", "khaki", "wheat"},
	                                     {"green", "chartreuse", "lime", "honeydew", "olive"},
	                                     {"cyan", "aqua", "turquoise"},
	                                     {"blue", "navy"},
	                                     {"pink", "orchid", "rose", "thistle", "salmon", "tan"},
	                                     {"purple", "magenta", "plum", "fuchsia", "violet"},
	                                     {"brown"},
	                                     {"grey", "gray", "black"},
	                                     {"white", "silver", "cornsilk"}};
	absl::c_sort(color_list, [&](const HighlightColorInfo &a, const HighlightColorInfo &b) {
		// find the group index of this color
		auto a_group = FindColorGroup(color_groups, a.color_name);
		auto b_group = FindColorGroup(color_groups, b.color_name);
		if (a_group != b_group) {
			return a_group < b_group;
		}
		// for colors in the same group - sort on hue, followed by luminosity
		auto a_hue = GetHue(a);
		auto b_hue = GetHue(b);

		if (a_hue != b_hue) {
			return a_hue < b_hue;
		}
		return GetLum(a) < GetLum(b);
	});

	// now print the colors
	for (auto &color_info_ref : color_list) {
		auto &color_info = color_info_ref.get();
		auto color = static_cast<PrintColor>(color_info.code);
		highlighter.PrintText(color_info.color_name, PrintOutput::STDOUT, color, intensity);
		state.Print(" ");
	}
	state.Print("\n");
	return MetadataResult::SUCCESS;
}

MetadataResult SetReadLineVersion(ShellState &state, const std::vector<std::string> &args) {
	if (args[1] == "linenoise") {
#ifdef HAVE_LINENOISE
		state.rl_version = ReadLineVersion::LINENOISE;
		return MetadataResult::SUCCESS;
#else
		state.Print("linenoise is not available in this build");
		return MetadataResult::FAIL;
#endif
	} else if (args[1] == "fallback") {
		state.rl_version = ReadLineVersion::FALLBACK;
		return MetadataResult::SUCCESS;
	}
	return MetadataResult::PRINT_USAGE;
}

MetadataResult SetPager(ShellState &state, const std::vector<std::string> &args) {
	if (args.size() == 1) {
		// Show current pager status
		const auto mode_str = [&]() -> std::string_view {
			switch (state.pager_mode) {
			case PagerMode::PAGER_OFF:
				return "off";
			case PagerMode::PAGER_ON:
				return "on";
			case PagerMode::PAGER_AUTOMATIC:
				return "automatic";
			}
			return {};
		}();
		state.Print(absl::StrCat("Pager mode: ", mode_str, "\n"));
		if (state.pager_mode == PagerMode::PAGER_AUTOMATIC) {
			if (state.max_width == 0) {
				state.Print(absl::StrCat("Trigger pager when rows exceed ", state.pager_min_rows,
				                         " or result set is wider than terminal"));
			} else {
				state.Print(absl::StrCat("Trigger pager when rows exceed ", state.pager_min_rows,
				                         " or result set is wider than ", state.max_width, " characters"));
			}
		}
		if (state.pager_mode != PagerMode::PAGER_OFF || !state.pager_command.empty()) {
			state.Print(absl::StrCat("Pager command: ", state.pager_command, "\n"));
		}
		return MetadataResult::SUCCESS;
	}
	if (args[1] == "set_row_threshold") {
		if (args.size() != 3) {
			return MetadataResult::PRINT_USAGE;
		}
		idx_t limit = (idx_t)state.StringToInt(args[2]);
		state.pager_min_rows = limit;
		return MetadataResult::SUCCESS;
	}
	if (args.size() != 2) {
		return MetadataResult::PRINT_USAGE;
	}
	if (args[1] == "on") {
		state.pager_mode = PagerMode::PAGER_ON;
		if (state.pager_command.empty()) {
			state.pager_command = state.GetSystemPager();
		}
	} else if (args[1] == "off") {
		state.pager_mode = PagerMode::PAGER_OFF;
	} else if (args[1] == "automatic") {
		state.pager_mode = PagerMode::PAGER_AUTOMATIC;
	} else {
		state.pager_command = args[1];
	}
	return MetadataResult::SUCCESS;
}

static const MetadataCommand metadata_commands[] = {
    {"about", 0, ToggleAbout, "", "Show information about SereneDB", 0, ""},
#ifdef HAVE_LINENOISE
    {"auto_format", 2, ToggleAutoFormat, "on|off", "Automatically format SQL before execution.  Default OFF", 3, ""},
#endif
    {"bail", 2, ToggleBail, "on|off", "Stop after hitting an error.  Default OFF", 3, ""},
    {"binary", 2, ToggleBinary, "on|off", "Turn binary output on or off.  Default OFF", 3, ""},
    {"cd", 2, ChangeDirectory, "DIRECTORY", "Change the working directory to DIRECTORY", 0, ""},
    {"changes", 2, ToggleChanges, "on|off", "Show number of rows changed by SQL", 3, ""},
    {"columns", 1, SetColumnRendering, "", "Column-wise rendering of query results", 0, ""},
    {"connect_command", 0, SetConnectCommand, "COMMAND", "Set the command executed by -connect", 0,
     "Placeholders of the form {parameter|default} are replaced by the -host/-port/-token arguments"},
#ifdef HAVE_LINENOISE
    {"comment", 2, SetHighlightingColor<DeprecatedHighlightColors::COMMENT>, "?COLOR?",
     "DEPRECATED: Sets the syntax highlighting color used for comment values", 0, nullptr},
    {"constant", 2, SetHighlightingColor<DeprecatedHighlightColors::CONSTANT>, "?COLOR?",
     "DEPRECATED: Sets the syntax highlighting color used for constant values", 0, nullptr},
    {"cont", 2, SetHighlightingColor<DeprecatedHighlightColors::CONT>, "?COLOR?",
     "DEPRECATED: Sets the syntax highlighting color used for continuation markers", 0, nullptr},
    {"cont_sel", 2, SetHighlightingColor<DeprecatedHighlightColors::CONT_SEL>, "?COLOR?",
     "DEPRECATED: Sets the syntax highlighting color used for continuation markers", 0, nullptr},
#endif
    {"decimal_sep", 0, SetDecimalSep, "SEP",
     "Sets the decimal separator used when rendering numbers. Only for duckbox mode.", 3, ""},
    {"databases", 1, ShowDatabases, "", "List names and files of attached databases", 2, ""},
    {"docs", 0, ShowDocumentation, "?NAME|PATH|NUMBER?", "Show the SereneDB documentation for NAME, PATH or NUMBER", 3,
     "Notes:\n\t* With no argument, lists the top-level documentation sections\n"
     "\t* NAME is looked up among objects, sections and pages (e.g. .docs date_trunc)\n"
     "\t* PATH is an exact entry path (e.g. .docs sql/indexes/index.md)\n"
     "\t* NUMBER opens an item of the last list (e.g. .docs 2)\n"
     "\t* When several entries match, they are listed by number and --all renders every match\n"
     "\t* --search QUERY ranks every page, --kind KIND lists one kind of object and --list PREFIX prints paths"},
    {
        "dump",
        0,
        DumpTable,
        "?TABLE?",
        "Render database content as SQL",
        0,
        "Options:\n\t--newlines\tAllow unescaped newline characters in output\nTABLE is a LIKE pattern for the tables "
        "to dump\nAdditional LIKE patterns can be given in subsequent arguments",
    },
    {"display_colors", 0, DisplayColors, "[bold|underline]", "Display all terminal colors and their names", 0, ""},
    {"echo", 2, ToggleEcho, "on|off", "Turn command echo on or off", 3, ""},
    {"edit", 0, nullptr, "", "Opens an external text editor to edit a query.", 0,
     "Notes:\n\t* The editor is read from the environment variables\n\t  {ENV}EDITOR, EDITOR, VISUAL in-order\n\t* "
     "If "
     "none of these are set, the default editor is vi\n\t* \\e can be used as an alias for .edit"},
#ifdef HAVE_LINENOISE
    {"error", 2, SetHighlightingColor<DeprecatedHighlightColors::ERROR>, "?COLOR?",
     "DEPRECATED: Sets the syntax highlighting color used for errors", 0, nullptr},
#endif
    {"excel", 0, SetOutputExcel, "", "Display the output of next command in spreadsheet", 0,
     "--bom\tPut a UTF8 byte-order mark on intermediate file"},
    {"exit", 0, ExitProcess, "?CODE?", "Exit this program with return-code CODE", 0, ""},
    {"headers", 2, ToggleHeaders, "on|off", "Turn display of headers on or off", 0, ""},
    {"help", 0, ShowHelp, "?-all? ?PATTERN?", "Show help text for PATTERN (.help agent: the agent mode)", 0, ""},
    {"highlight", 2, ToggleHighlighting, "on|off", "Toggle syntax highlighting in the shell on/off", 0, ""},
    {"highlight_colors", 0, SetHighlightColors, "OPTIONS", "Configure highlighting colors", 0, ""},
    {"highlight_errors", 2, ToggleHighlightErrors, "on|off", "Turn highlighting of errors on or off", 0, ""},
    {"highlight_mode", 2, ToggleHighlightMode, "mixed|dark|light", "Toggle the highlight mode to dark or light mode", 0,
     ""},
    {"highlight_results", 2, ToggleHighlightResult, "on|off", "Turn highlighting of results on or off", 0, ""},
    {"history", 0, PrintHistory, "?N?", "Show the command history with syntax highlighting", 0,
     "If N is given, only the last N entries are shown.\nUse the shell_history() table function to query the history."},
    {"import", 0, ImportData, "FILE TABLE", "Import data from FILE into TABLE", 0,
     "Options:\n\t--csv\tImport data from CSV (read_csv)\n\t--json\tImport data from JSON "
     "(read_json)\n\t--parquet\tImport data from Parquet (read_parquet)\n\t--[parameter] [value]\tProvides a parameter "
     "to the reader function\n\tNotes:\n\t* If TABLE does not exist, it is created.\n\t* If file type is not selected, "
     "the input mode is derived from the file extension\n\t* Generic parameters are passed to the reader functions"},
    {"indexes", 0, ShowIndexes, "?TABLE?", "Show names of indexes", 0,
     "Notes:\n\t* If TABLE is specified, only show indexes for\n\t  tables matching TABLE using the LIKE operator."},
    {"indices", 0, ShowIndexes, "?TABLE?", "Show names of indexes", 0},
#ifdef HAVE_LINENOISE
    {"keyword", 2, SetHighlightingColor<DeprecatedHighlightColors::KEYWORD>, "?COLOR?",
     "DEPRECATED: Sets the syntax highlighting color used for keywords", 0, nullptr},
#endif
    {"last", 1, RenderLastResult, "",
     "Render the last result in full (after EXPLAIN ANALYZE: the full, expanded query tree)", 0, ""},
    {"large_number_rendering", 2, SetLargeNumberRendering, "MODE",
     "Toggle readable rendering of large numbers (duckbox only)", 0, "Mode: all|footer|off"},
    {"log", 2, ToggleLog, "FILE|off", "Turn logging on or off.  FILE can be stderr/stdout", 0, ""},
    {"manual", 2, ShowManual, "FUNCTION", "Show the manual page for a SQL function", 0,
     "Displays the signatures, descriptions and examples of all overloads of FUNCTION.\n"
     "FUNCTION may be qualified: [database.][schema.]function."},
    {"maxbytes", 0, SetMaxBytes, "COUNT",
     "Sets the maximum number of bytes of rows for display (0 = all). Only for markdown mode in -agent mode.", 0, ""},
    {"maxcellwidth", 0, SetMaxCellWidth, "COUNT",
     "Sets the maximum number of characters per cell (0 = all). Only for markdown mode in -agent mode.", 0, ""},
    {"maxrows", 0, SetMaxRows, "COUNT",
     "Sets the maximum number of rows for display (default: 40, -1 = all). Only for duckbox mode and for markdown "
     "mode in -agent mode.",
     0, ""},
    {"maxwidth", 0, SetMaxWidth, "COUNT",
     "Sets the maximum width in characters. 0 defaults to terminal width. Only for duckbox mode.", 0, ""},
    {"mode", 0, SetOutputMode, "MODE ?TABLE?", "Set output mode", 0,
     "MODE is one of:\n\tascii\tColumns/rows delimited by 0x1F and 0x1E\n\tbox\tTables using unicode box-drawing "
     "characters\n\tcsv\tComma-separated values\n\tcolumn\tOutput in columns. (See .width)\n\tduckbox\tTables "
     "with extensive features\n\thtml\tHTML <table> code\n\tinsert\tSQL insert statements for TABLE\n\t"
     "json\tResults in a JSON array\n\tjsonlines\tResults in a NDJSON\n\tlatex\tLaTeX tabular environment code\n\t"
     "line\tOne value per line\n\tlist\tValues delimited by \"|\"\n\tmarkdown\tMarkdown table format\n\t"
     "psql\tpsql's output, tuned by \\pset, \\a, \\x and \\t\n\t"
     "quote\tEscape answers as for SQL\n\ttable\tASCII-art table\n\ttabs\tTab-separated values\n\ttcl\tTCL list "
     "elements\n\ttrash\tNo output"},
#ifdef HAVE_LINENOISE
    {"multiline", 1, ToggleMultiLine, "", "Sets the render mode to multi-line", 0, ""},
#endif
    {"nullvalue", 2, ShellState::SetNullValue, "STRING", "Use STRING in place of NULL values", 0, ""},

    {"once", 0, SetOutputOnce, "?FILE?", "Output for the next SQL command only to FILE", 0,
     "If FILE begins with '|' then open as a pipe\n\t--bom\tPut a UTF8 byte-order mark at the beginning\n\t-e\tSend "
     "output to the system text editor\n\t-x\tSend output as CSV to a spreadsheet (same as \".excel\")"},
    {"output", 0, SetOutput, "?FILE?", "Send output to FILE or stdout if FILE is omitted", 0,
     "If FILE begins with '|' then open as a pipe\n\t--bom\tPut a UTF8 byte-order mark at the beginning\n\t-e\tSend "
     "output to the system text editor\n\t-x\tSend output as CSV to a spreadsheet (same as \".excel\")"},
    {"pager", 0, SetPager, "OPTIONS", "Control pager usage for output", 0,
     "Options:\n\t[on|off|automatic]\tToggle pager mode (default: automatic)\n\tset_[row|column]_threshold "
     "THRESHOLD\tIn automatic mode, trigger the pager when the result has more rows/columns than "
     "this\n\t[pager_command]\tSet the pager command to invoke\nNote: Set {ENV}PAGER or PAGER environment variable "
     "or <cmd> to configure default pager"},
    {"print", 0, PrintArguments, "STRING...", "Print literal STRING", 3, ""},
    {"progress_bar", 0, ConfigureProgressBar, "OPTIONS", "Configure the progress bar display", 0,
     "OPTIONS:\n\t--add [COMPONENT]\tAdd a component to the progress bar\n\t--clear\tClear all components"},
    {"prompt", 0, SetPrompt, "MAIN CONTINUE", "Replace the standard prompts", 0, ""},

    {"quit", 0, QuitProcess, "", "Exit this program", 0, ""},
    {"read", 2, ReadFromFile, "FILE", "Read input from FILE", 3, ""},
    {"read_line_version", 2, SetReadLineVersion, "linenoise|fallback",
     "Sets the library used for processing interactive input", 0, ""},
#ifdef HAVE_LINENOISE
    {"render_completion", 2, ToggleCompletionRendering, "on|off",
     "Toggle displaying of completion prompts in the shell on/off", 0, ""},
    {"render_errors", 2, ToggleErrorRendering, "on|off", "Toggle rendering of errors in the shell on/off", 0, ""},
#endif
    {"rows", 1, SetRowRendering, "", "Row-wise rendering of query results (default)", 0, ""},
    {"safe_mode", 0, ShellState::EnableSafeMode, "", "Enable safe-mode", 0, ""},
    {"separator", 0, ShellState::SetSeparator, "COL ?ROW?", "Change the column and row separators", 0, ""},
    {"serve_command", 0, SetServeCommand, "COMMAND", "Set the command executed by -serve", 0,
     "Placeholders of the form {parameter|default} are replaced by the -host/-port/-token arguments"},
    {"schema", 0, DisplaySchemas, "?PATTERN?", "Show the CREATE statements matching PATTERN", 0,
     "By default the schema is pretty-printed using the SQL formatter.\nOptions:\n\t--no-indent\tPrint the schema as "
     "it is stored, without formatting\n\t--no-format\tAlias for --no-indent\n\t--indent\tForce pretty-printing (the "
     "default)\n\t--format\tAlias for --indent"},
    {"shell", 0, RunShellCommand, "CMD ARGS...", "Run CMD ARGS... in a system shell", 0, ""},
    {"show", 1, ShowConfiguration, "", "Show the current values for various settings", 0, ""},
#ifdef HAVE_LINENOISE
    {"singleline", 1, ToggleSingleLine, "", "Sets the render mode to single-line", 0, ""},
#endif
    {"startup_text", 2, SetStartupText, "none|version|all",
     "Start-up text to display. Set this as the first line in {RC}", 0, ""},
    {"system", 0, RunShellCommand, "CMD ARGS...", "Run CMD ARGS... in a system shell", 0, ""},
    {"tables", 0, ShowTables, "?TABLE?", "List names of tables matching LIKE pattern TABLE", 2, ""},
    {"thousand_sep", 0, SetThousandSep, "SEP",
     "Sets the thousand separator used when rendering numbers. Only for duckbox mode.", 4, ""},
    {"timer", 0, ShellState::ToggleTimer, "on|off [DIGITS]",
     "Turn SQL timer on or off, DIGITS decimals for the real time (default 3)", 0, ""},
    {"version", 1, ShowVersion, "", "Show the version", 0, ""},
    {"web", 1, OpenProfileWeb, "", "Open the last query profile (EXPLAIN ANALYZE) in a web browser", 0, ""},
    {"width", 0, SetWidths, "NUM1 NUM2 ...", "Set minimum column widths for columnar output", 0,
     "Negative values right-justify"},
#if defined(_WIN32) || defined(WIN32)
    {"utf8", 1, [](ShellState &, const std::vector<std::string> &) -> MetadataResult { return MetadataResult::SUCCESS; }, "",
     "Deprecated. This option is accepted for compatibility but has no effect.", 0, ""},
#endif
    {nullptr, 0, nullptr, 0, nullptr}};

bool ShouldPrintCommand(const MetadataCommand &command, const std::string &glob_pattern) {
	if (!command.extra_description) {
		return false;
	}
	if (absl::StrContains(command.description, "DEPRECATED")) {
		return false;
	}
	// check if the command matches the pattern
	if (glob_pattern.empty()) {
		// no pattern - always matches
		return true;
	}
	// explicit pattern provided - glob
	return ShellState::StringGlob(glob_pattern.c_str(), command.command);
}

struct PrintCommandInfo {
	std::string command_name;
	std::string first_part;
	std::string second_part;
	HighlightElementType first_part_highlight = HighlightElementType::NONE;
};

idx_t ShellState::PrintHelp(const char *pattern) {
	bool print_extended = false;
	std::string glob_pattern;
	if (pattern) {
		// if a pattern is provided we always print extended info
		print_extended = true;
		if (StringUtil::Equals(pattern, "-a") || StringUtil::Equals(pattern, "-all") ||
		    StringUtil::Equals(pattern, "--all")) {
			// --all matches all commands
			glob_pattern.clear();
		} else {
			glob_pattern = absl::StrCat(pattern, "*");
		}
	}

	constexpr idx_t MIN_SPACING = 4;
	constexpr idx_t SPACING_PER_LAYER = 2;
	std::vector<PrintCommandInfo> print_info_list;
	// gather a list of all print statements
	for (idx_t i = 0; metadata_commands[i].command; i++) {
		auto &command = metadata_commands[i];
		if (!ShouldPrintCommand(command, glob_pattern)) {
			continue;
		}
		PrintCommandInfo print_info;
		print_info.command_name = absl::StrCat(".", command.command);
		absl::StrAppend(&print_info.first_part, " ", command.usage);
		print_info.second_part = FormatHelpText(command.description);
		print_info.first_part_highlight = HighlightElementType::STRING_CONSTANT;
		print_info_list.push_back(std::move(print_info));

		if (print_extended) {
			// process extended info
			PrintCommandInfo current_command;
			bool first_part = true;
			bool after_newline = true;
			auto extra_description = FormatHelpText(command.extra_description);
			for (auto c = extra_description.c_str(); *c; c++) {
				if (*c == '\n') {
					// newline - flush the current command and reset
					print_info_list.push_back(std::move(current_command));
					current_command = PrintCommandInfo();
					first_part = true;
					after_newline = true;
				} else if (*c == '\t') {
					// tab
					if (after_newline) {
						// tab right after newline - add spaces
						current_command.first_part.append(SPACING_PER_LAYER, ' ');
					} else {
						// tab not right after newline move to second part
						if (!first_part) {
							THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
							                ERR_MSG("Failed to parse extra description for command \"", command.command,
							                        "\" - only one tab (switch from first -> second part) was expected"));
						}
						first_part = false;
					}
				} else {
					if (after_newline) {
						// add one more "layer" to commands
						current_command.first_part.append(SPACING_PER_LAYER, ' ');
						if (*c == '-') {
							current_command.first_part_highlight = HighlightElementType::STRING_CONSTANT;
						}
					}
					after_newline = false;
					if (first_part) {
						current_command.first_part += *c;
					} else {
						current_command.second_part += *c;
					}
				}
			}
			if (!current_command.first_part.empty()) {
				// push final command
				print_info_list.push_back(std::move(current_command));
			}
		}
	}
	// figure out alignment based on the total first part print size
	idx_t max_lhs_size = 0;
	for (auto &print_info : print_info_list) {
		if (print_info.second_part.empty()) {
			// only print info with two parts needs to influence padding
			continue;
		}
		idx_t lhs_size = print_info.command_name.size() + print_info.first_part.size() + MIN_SPACING;
		if (lhs_size > max_lhs_size) {
			max_lhs_size = lhs_size;
		}
	}

	// print
	for (auto &print_info : print_info_list) {
		idx_t lhs_size = print_info.command_name.size() + print_info.first_part.size();
		std::string spaces;
		if (!print_info.second_part.empty()) {
			// only add padding for lines that have extra info
			spaces.assign(max_lhs_size - lhs_size, ' ');
		}
		ShellHighlight highlighter(*this);
		if (!print_info.command_name.empty()) {
			highlighter.PrintText(print_info.command_name, PrintOutput::STDOUT, HighlightElementType::KEYWORD);
		}
		highlighter.PrintText(print_info.first_part, PrintOutput::STDOUT, print_info.first_part_highlight);
		Print(absl::StrCat(spaces, print_info.second_part.c_str(), "\n"));
	}
	if (!print_extended) {
		Print("\nRun .help --all for extended information\n");
#ifdef HAVE_LINENOISE
		Print("Run .help shortcuts for keyboard shortcuts\n");
#endif
		Print("Run \\? for the psql backslash commands\n");
	}
	return print_info_list.size();
}

std::vector<std::string> ShellState::GetMetadataCompletions(const char *zLine, idx_t nLine) {
	char zBuf[1000];
	std::vector<std::string> result;
	for (idx_t c = 0; metadata_commands[c].command; c++) {
		auto &command = metadata_commands[c];
		auto &line = command.command;
		bool found_match = true;
		idx_t line_pos;
		zBuf[0] = '.';
		for (line_pos = 0; !IsSpace(line[line_pos]) && line[line_pos] && line_pos + 2 < sizeof(zBuf); line_pos++) {
			zBuf[line_pos + 1] = line[line_pos];
			if (line_pos + 1 < nLine && line[line_pos] != zLine[line_pos + 1]) {
				// only match prefixes for auto-completion, i.e. ".sh" matches ".shell"
				found_match = false;
				break;
			}
		}
		zBuf[line_pos + 1] = '\0';
		if (found_match && line_pos + 1 >= nLine) {
			result.push_back(zBuf);
		}
	}
	return result;
}

optional_ptr<const MetadataCommand> ShellState::FindMetadataCommand(const std::string &option, std::string &error_msg) const {
	idx_t n = option.size();
	for (idx_t command_idx = 0; metadata_commands[command_idx].command; command_idx++) {
		auto &command = metadata_commands[command_idx];
		idx_t match_size = command.match_size ? command.match_size : n;
		if (n < match_size || strncmp(option.c_str(), command.command, n) != 0) {
			continue;
		}
		return command;
	}
	// no command found
	std::vector<std::string> command_names;
	for (idx_t command_idx = 0; metadata_commands[command_idx].command; command_idx++) {
		auto &command = metadata_commands[command_idx];
		command_names.push_back(absl::StrCat(".", command.command));
	}
	error_msg = absl::StrCat("Unknown Command Error: Unrecognized command '", option, "'\n",
	                         StringUtil::CandidatesErrorMessage(command_names, option, "Did you mean"),
	                         "\nRun '.help' for more information.");
	return nullptr;
}

} // namespace duckdb_shell
