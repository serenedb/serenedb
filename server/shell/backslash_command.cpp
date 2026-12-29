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

#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cerrno>
#include <cstdio>
#include <cstring>

#include "iresearch/io/files/file_system.hpp"
#include "server/shell/state.hpp"

namespace duckdb_shell {
namespace {

class BackslashLine {
 public:
  explicit BackslashLine(std::string_view line_p) : line(line_p) {}

  bool NextCommand(std::string& name) {
    SkipSpaces();
    if (position >= line.size() || line[position] != '\\') {
      return false;
    }
    auto start = ++position;
    while (position < line.size() && !ShellState::IsSpace(line[position]) &&
           line[position] != '\\') {
      position++;
    }
    name = line.substr(start, position - start);
    return true;
  }

  bool NextArgument(std::string& argument) {
    SkipSpaces();
    if (position >= line.size() || line[position] == '\\') {
      return false;
    }
    argument.clear();
    quoted = false;
    while (position < line.size() && !ShellState::IsSpace(line[position]) &&
           line[position] != '\\') {
      auto c = line[position];
      if (c == '\'') {
        ReadSingleQuoted(argument);
      } else if (c == '"') {
        ReadDoubleQuoted(argument);
      } else {
        argument += c;
        position++;
      }
    }
    return true;
  }

  bool NextFileArgument(std::string& argument) {
    SkipSpaces();
    if (position < line.size() && line[position] == '|') {
      argument = RestOfLine();
      return true;
    }
    return NextArgument(argument);
  }

  std::string RestOfLine() {
    SkipSpaces();
    auto end = line.size();
    while (end > position && ShellState::IsSpace(line[end - 1])) {
      end--;
    }
    std::string rest(line.substr(position, end - position));
    position = line.size();
    return rest;
  }

  bool LastArgumentQuoted() const { return quoted; }

 private:
  void SkipSpaces() {
    while (position < line.size() && ShellState::IsSpace(line[position])) {
      position++;
    }
  }

  static bool IsOctalDigit(char c) { return c >= '0' && c <= '7'; }

  void ReadSingleQuoted(std::string& argument) {
    quoted = true;
    position++;
    while (position < line.size()) {
      auto c = line[position++];
      if (c == '\'') {
        if (position < line.size() && line[position] == '\'') {
          argument += '\'';
          position++;
          continue;
        }
        return;
      }
      if (c != '\\' || position >= line.size()) {
        argument += c;
        continue;
      }
      c = line[position++];
      if (c == 'n') {
        argument += '\n';
      } else if (c == 't') {
        argument += '\t';
      } else if (c == 'b') {
        argument += '\b';
      } else if (c == 'r') {
        argument += '\r';
      } else if (c == 'f') {
        argument += '\f';
      } else if (c == 'x' && position < line.size() &&
                 absl::ascii_isxdigit(line[position])) {
        int value = absl::HexDigitValue(line[position++]);
        if (position < line.size() && absl::ascii_isxdigit(line[position])) {
          value = value * 16 + absl::HexDigitValue(line[position++]);
        }
        argument += static_cast<char>(value);
      } else if (IsOctalDigit(c)) {
        int value = c - '0';
        for (idx_t digits = 1; digits < 3 && position < line.size() &&
                               IsOctalDigit(line[position]);
             digits++) {
          value = value * 8 + line[position++] - '0';
        }
        argument += static_cast<char>(value);
      } else {
        argument += c;
      }
    }
  }

  void ReadDoubleQuoted(std::string& argument) {
    quoted = true;
    argument += line[position++];
    while (position < line.size()) {
      auto c = line[position++];
      argument += c;
      if (c == '"') {
        return;
      }
    }
  }

  std::string_view line;
  idx_t position = 0;
  bool quoted = false;
};

void PrintInfo(std::string_view text) {
  fwrite(text.data(), 1, text.size(), stdout);
}

bool IsPrefixOf(const char* value, const char* word, idx_t min_length) {
  auto length = strlen(value);
  if (length < min_length || length > strlen(word)) {
    return false;
  }
  for (idx_t i = 0; i < length; i++) {
    if (absl::ascii_tolower(value[i]) != word[i]) {
      return false;
    }
  }
  return true;
}

bool ParsePsqlBoolean(const char* value, bool& result) {
  if (IsPrefixOf(value, "true", 1) || IsPrefixOf(value, "yes", 1) ||
      IsPrefixOf(value, "on", 2) || strcmp(value, "1") == 0) {
    result = true;
    return true;
  }
  if (IsPrefixOf(value, "false", 1) || IsPrefixOf(value, "no", 1) ||
      IsPrefixOf(value, "off", 2) || strcmp(value, "0") == 0) {
    result = false;
    return true;
  }
  return false;
}

bool IsDuckDBMode(const std::string& name) {
  const auto spec = ShellState::FindOutputMode(name);
  return spec && spec->mode != RenderMode::PSQL;
}

std::string DuckDBModeNames() {
  std::string names;
  for (auto& entry : ShellState::OutputModes()) {
    if (entry.mode == RenderMode::PSQL) {
      continue;
    }
    absl::StrAppend(&names, names.empty() ? "" : ", ", entry.name);
  }
  return names;
}

std::string PrintFormatName(ShellState& state) {
  if (state.mode != RenderMode::PSQL) {
    return ShellState::ModeToString(state.mode);
  }
  switch (state.psql_format) {
    case PsqlFormat::UNALIGNED:
      return "unaligned";
    case PsqlFormat::CSV:
      return "csv";
    default:
      return "aligned";
  }
}

const char* ExpandedName(ShellState& state) {
  if (state.mode != RenderMode::PSQL) {
    return state.mode == RenderMode::LINE ? "on" : "off";
  }
  switch (state.psql_expanded) {
    case PsqlExpanded::ON:
      return "on";
    case PsqlExpanded::AUTO:
      return "auto";
    default:
      return "off";
  }
}

bool IsZeroSeparator(const std::string& separator) {
  return separator.size() == 1 && separator[0] == '\0';
}

std::string QuoteSetting(std::string_view value) {
  std::string result = "'";
  for (auto c : value) {
    if (c == '\n') {
      result += "\\n";
    } else if (c == '\'') {
      result += "\\'";
    } else {
      result += c;
    }
  }
  result += "'";
  return result;
}

void AddHelpLine(std::string& help, std::string_view command,
                 std::string_view description) {
  absl::StrAppend(
    &help, "  ", command,
    std::string(command.size() < 23 ? 23 - command.size() : 1, ' '),
    description, "\n");
}

enum class ClientCopyTarget : uint8_t {
  FILE,
  SHELL,
  PROCESS,
};

struct ClientCopy {
  std::string before;
  bool from = false;
  ClientCopyTarget target = ClientCopyTarget::SHELL;
  std::string file;
  std::string after;
};

void SkipQuoted(const std::string& text, idx_t& position) {
  auto quote = text[position++];
  while (position < text.size()) {
    if (text[position++] != quote) {
      continue;
    }
    if (position < text.size() && text[position] == quote) {
      position++;
      continue;
    }
    return;
  }
}

std::string Trim(const std::string& text) {
  idx_t start = 0;
  auto end = text.size();
  while (start < end && ShellState::IsSpace(text[start])) {
    start++;
  }
  while (end > start && ShellState::IsSpace(text[end - 1])) {
    end--;
  }
  return text.substr(start, end - start);
}

bool ParseClientCopy(const std::string& arguments, ClientCopy& copy,
                     std::string& error) {
  if (Trim(arguments).empty()) {
    error = "arguments required";
    return false;
  }
  auto size = arguments.size();
  idx_t position = 0;
  idx_t depth = 0;
  bool seen_token = false;
  idx_t direction_start = std::string::npos;
  while (position < size) {
    auto c = arguments[position];
    if (ShellState::IsSpace(c)) {
      position++;
      continue;
    }
    if (c == '\'' || c == '"') {
      SkipQuoted(arguments, position);
      seen_token = true;
      continue;
    }
    if (c == '(') {
      depth++;
      position++;
      seen_token = true;
      continue;
    }
    if (c == ')') {
      depth -= depth > 0 ? 1 : 0;
      position++;
      continue;
    }
    auto start = position;
    while (position < size && !ShellState::IsSpace(arguments[position]) &&
           arguments[position] != '(' && arguments[position] != ')' &&
           arguments[position] != '\'' && arguments[position] != '"') {
      position++;
    }
    auto word = arguments.substr(start, position - start);
    if (depth == 0 && seen_token &&
        (absl::EqualsIgnoreCase(word, "from") ||
         absl::EqualsIgnoreCase(word, "to"))) {
      direction_start = start;
      copy.from = absl::EqualsIgnoreCase(word, "from");
      break;
    }
    seen_token = true;
  }
  if (direction_start == std::string::npos) {
    error = "parse error at end of line";
    return false;
  }
  copy.before = Trim(arguments.substr(0, direction_start));
  while (position < size && ShellState::IsSpace(arguments[position])) {
    position++;
  }
  if (position >= size) {
    error = "parse error at end of line";
    return false;
  }
  if (arguments[position] == '\'') {
    position++;
    bool closed = false;
    while (position < size) {
      auto c = arguments[position++];
      if (c == '\'') {
        if (position < size && arguments[position] == '\'') {
          copy.file += '\'';
          position++;
          continue;
        }
        closed = true;
        break;
      }
      copy.file += c;
    }
    if (!closed) {
      error = "unterminated quoted string";
      return false;
    }
    copy.target = ClientCopyTarget::FILE;
  } else {
    auto start = position;
    while (position < size && !ShellState::IsSpace(arguments[position]) &&
           arguments[position] != ';') {
      position++;
    }
    auto word = arguments.substr(start, position - start);
    if (absl::EqualsIgnoreCase(word, "stdin") ||
        absl::EqualsIgnoreCase(word, "stdout")) {
      copy.target = ClientCopyTarget::SHELL;
    } else if (absl::EqualsIgnoreCase(word, "pstdin") ||
               absl::EqualsIgnoreCase(word, "pstdout")) {
      copy.target = ClientCopyTarget::PROCESS;
    } else if (absl::EqualsIgnoreCase(word, "program")) {
      error = "PROGRAM is not supported";
      return false;
    } else {
      copy.target = ClientCopyTarget::FILE;
      copy.file = word;
    }
  }
  copy.after = Trim(arguments.substr(position));
  return true;
}

MetadataResult ToResult(bool success) {
  return success ? MetadataResult::SUCCESS : MetadataResult::FAIL;
}

MetadataResult ToResult(SuccessState success) {
  return ToResult(success == SuccessState::SUCCESS);
}

MetadataResult RunBackslashCommand(ShellState& state,
                                   const std::string& command,
                                   BackslashLine& line,
                                   std::string_view query_buffer,
                                   bool& query_consumed) {
  std::string argument;
  auto context = absl::StrCat("\\", command);
  if (command == "q" || command == "quit") {
    state.quit_requested = true;
    return MetadataResult::EXIT;
  }
  if (command == "?") {
    line.NextArgument(argument);
    state.PrintBackslashHelp();
    return MetadataResult::SUCCESS;
  }
  if (command == "echo") {
    bool newline = true;
    bool first = true;
    std::string text;
    while (line.NextArgument(argument)) {
      if (first && newline && !line.LastArgumentQuoted() && argument == "-n") {
        newline = false;
        continue;
      }
      absl::StrAppend(&text, first ? "" : " ", argument);
      first = false;
    }
    if (newline) {
      text += '\n';
    }
    PrintInfo(text);
    return MetadataResult::SUCCESS;
  }
  if (command == "e" && state.safe_mode) {
    state.Print(PrintOutput::STDERR, "\\e cannot be used in -safe mode\n");
    return MetadataResult::FAIL;
  }
  if (command == "i" || command == "include") {
    if (!line.NextArgument(argument)) {
      state.Print(PrintOutput::STDERR,
                  absl::StrCat(context, ": missing required argument\n"));
      return MetadataResult::FAIL;
    }
    return ToResult(
      state.ReadFromFile(duckdb::FileSystem::ExpandPath(argument, nullptr)));
  }
  if (command == "o" || command == "out") {
    std::vector<std::string> arguments{"output"};
    if (line.NextFileArgument(argument)) {
      arguments.push_back(argument);
    }
    return ToResult(state.SetOutputFile(arguments, OutputCommand::OUTPUT));
  }
  if (command == "g" || command == "gx") {
    std::string target;
    line.NextFileArgument(target);
    auto query =
      query_buffer.empty() ? state.last_query : std::string(query_buffer);
    query_consumed = true;
    if (query.empty()) {
      return MetadataResult::SUCCESS;
    }
    return ToResult(state.RunQueryBuffer(query, target, command == "gx"));
  }
  if (command == "x") {
    auto value = line.NextArgument(argument) ? argument.c_str() : nullptr;
    return ToResult(
      state.SetPrintOption("expanded", value, state.quiet, context.c_str()));
  }
  if (command == "a") {
    auto aligned = state.mode == RenderMode::PSQL &&
                   state.psql_format == PsqlFormat::ALIGNED;
    auto format = aligned ? "unaligned" : "aligned";
    return ToResult(
      state.SetPrintOption("format", format, state.quiet, context.c_str()));
  }
  if (command == "t") {
    auto value = line.NextArgument(argument) ? argument.c_str() : nullptr;
    return ToResult(
      state.SetPrintOption("tuples_only", value, state.quiet, context.c_str()));
  }
  if (command == "pset") {
    std::string option;
    if (!line.NextArgument(option)) {
      state.PrintPrintOptions();
      return MetadataResult::SUCCESS;
    }
    auto value = line.NextArgument(argument) ? argument.c_str() : nullptr;
    return ToResult(
      state.SetPrintOption(option, value, state.quiet, context.c_str()));
  }
  if (command == "timing") {
    auto enable = !ShellState::TimerEnabled();
    if (line.NextArgument(argument) &&
        !ParsePsqlBoolean(argument.c_str(), enable)) {
      state.Print(PrintOutput::STDERR,
                  absl::StrCat("unrecognized value \"", argument, "\" for \"",
                               context, "\": Boolean expected\n"));
      return MetadataResult::FAIL;
    }
    if (!state.SetTimer(enable)) {
      return MetadataResult::FAIL;
    }
    if (!state.quiet) {
      PrintInfo(enable ? "Timing is on.\n" : "Timing is off.\n");
    }
    return MetadataResult::SUCCESS;
  }
  if (command == "copy") {
    return ToResult(state.CopyClientSide(line.RestOfLine()));
  }
  if (command == "l" || command == "l+" || command == "list" ||
      command == "list+") {
    return ToResult(state.ExecuteSQL("SHOW DATABASES"));
  }
  if (!command.empty() && command[0] == 'd') {
    state.Print(PrintOutput::STDERR,
                absl::StrCat(context,
                             ": catalog commands are not supported; use "
                             ".tables, .schema or DESCRIBE instead\n"));
    return MetadataResult::FAIL;
  }
  state.Print(PrintOutput::STDERR,
              absl::StrCat("invalid command ", context, "\n"));
  if (!state.in && state.stdin_is_interactive) {
    state.Print(PrintOutput::STDERR, "Try \\? for help.\n");
  }
  return MetadataResult::FAIL;
}

}  // namespace

int ShellState::DoBackslashCommand(std::string_view text,
                                   std::string_view query_buffer,
                                   bool& query_consumed) {
  BackslashLine line(text);
  std::string command;
  std::string argument;
  while (line.NextCommand(command)) {
    auto result = MetadataResult::FAIL;
    try {
      result =
        RunBackslashCommand(*this, command, line, query_buffer, query_consumed);
    } catch (const std::exception& ex) {
      PrintDatabaseError(irs::pg::ToSqlError(ex));
    }
    if (result == MetadataResult::EXIT) {
      return 2;
    }
    if (result != MetadataResult::SUCCESS) {
      line.RestOfLine();
      return 1;
    }
    while (line.NextArgument(argument)) {
      Print(PrintOutput::STDERR,
            absl::StrCat("\\", command, ": extra argument \"", argument,
                         "\" ignored\n"));
    }
    if (query_consumed) {
      query_buffer = std::string_view();
    }
  }
  return 0;
}

const char* ShellState::PsqlNullValue() const {
  return null_value_set ? nullValue.c_str() : "";
}

bool ShellState::SetPrintOption(const std::string& name, const char* value,
                                bool silent, const char* context) {
  auto option = absl::AsciiStrToLower(name);
  auto fail = [&](std::string_view message) {
    Print(PrintOutput::STDERR, absl::StrCat(context, ": ", message, "\n"));
    return false;
  };
  auto info = [&](std::string_view message) {
    if (!silent) {
      PrintInfo(absl::StrCat(message, "\n"));
    }
    return true;
  };
  auto boolean_expected = [&] {
    return fail(absl::StrCat("unrecognized value \"", value, "\" for \"",
                             option, "\": Boolean expected"));
  };
  if (option == "format") {
    if (value) {
      auto format = absl::AsciiStrToLower(value);
      if (format == "aligned" || format == "wrapped") {
        mode = RenderMode::PSQL;
        psql_format = PsqlFormat::ALIGNED;
      } else if (format == "unaligned") {
        mode = RenderMode::PSQL;
        psql_format = PsqlFormat::UNALIGNED;
      } else if (format == "csv" && mode == RenderMode::PSQL) {
        psql_format = PsqlFormat::CSV;
      } else if (IsDuckDBMode(format)) {
        SetOutputMode(format, nullptr);
      } else {
        return fail(absl::StrCat(
          "format \"", value,
          "\" is not supported; use a psql format (aligned, unaligned, "
          "wrapped, csv, html, latex) or a shell mode (",
          DuckDBModeNames(), ")"));
      }
      cMode = mode;
    }
    return info(absl::StrCat("Output format is ", PrintFormatName(*this), "."));
  }
  if (option == "expanded" || option == "x" || option == "vertical") {
    if (mode == RenderMode::PSQL) {
      auto expanded = psql_expanded == PsqlExpanded::OFF ? PsqlExpanded::ON
                                                         : PsqlExpanded::OFF;
      bool on = false;
      if (value && absl::EqualsIgnoreCase(value, "auto")) {
        expanded = PsqlExpanded::AUTO;
      } else if (value && ParsePsqlBoolean(value, on)) {
        expanded = on ? PsqlExpanded::ON : PsqlExpanded::OFF;
      } else if (value) {
        return fail(absl::StrCat(
          "unrecognized value \"", value,
          "\" for \"expanded\"; available values are: on, off, auto"));
      }
      psql_expanded = expanded;
    } else {
      auto on = mode != RenderMode::LINE;
      if (value && absl::EqualsIgnoreCase(value, "auto")) {
        on = false;
      } else if (value && !ParsePsqlBoolean(value, on)) {
        return fail(absl::StrCat(
          "unrecognized value \"", value,
          "\" for \"expanded\"; available values are: on, off, auto"));
      }
      if (on) {
        mode = RenderMode::LINE;
      } else if (mode == RenderMode::LINE) {
        mode = RenderMode::DUCKBOX;
      }
      cMode = mode;
    }
    const std::string_view expanded = ExpandedName(*this);
    if (expanded == "auto") {
      return info("Expanded display is used automatically.");
    }
    return info(absl::StrCat("Expanded display is ", expanded, "."));
  }
  if (option == "tuples_only" || option == "t") {
    auto on = showHeader;
    if (value && !ParsePsqlBoolean(value, on)) {
      return boolean_expected();
    }
    if (mode == RenderMode::PSQL) {
      showHeader = !on;
    } else if (on) {
      mode = RenderMode::LIST;
      showHeader = false;
    } else {
      if (mode == RenderMode::LIST) {
        mode = RenderMode::DUCKBOX;
      }
      showHeader = true;
    }
    cMode = mode;
    ShellSetFlag(ShellFlags::SHFLG_HeaderSet);
    return info(on ? "Tuples only is on." : "Tuples only is off.");
  }
  if (option == "null") {
    if (value) {
      nullValue = value;
      null_value_set = true;
    }
    return info(absl::StrCat(
      "Null display is \"",
      mode == RenderMode::PSQL ? std::string_view{PsqlNullValue()} : nullValue,
      "\"."));
  }
  if (option == "fieldsep" || option == "fieldsep_zero") {
    if (option == "fieldsep_zero") {
      colSeparator.assign(1, '\0');
    } else if (value) {
      colSeparator = value;
    }
    if (IsZeroSeparator(colSeparator)) {
      return info("Field separator is zero byte.");
    }
    return info(absl::StrCat("Field separator is \"", colSeparator, "\"."));
  }
  if (option == "recordsep" || option == "recordsep_zero") {
    if (option == "recordsep_zero") {
      rowSeparator.assign(1, '\0');
    } else if (value) {
      rowSeparator = value;
    }
    if (IsZeroSeparator(rowSeparator)) {
      return info("Record separator is zero byte.");
    }
    if (rowSeparator == "\n") {
      return info("Record separator is <newline>.");
    }
    return info(absl::StrCat("Record separator is \"", rowSeparator, "\"."));
  }
  if (option == "csv_fieldsep") {
    if (value) {
      if (strlen(value) != 1) {
        return fail("csv_fieldsep must be a single one-byte character");
      }
      if (value[0] == '"' || value[0] == '\n' || value[0] == '\r') {
        return fail(
          "csv_fieldsep cannot be a double quote, a newline, or a carriage "
          "return");
      }
      psql_csv_separator = value[0];
    }
    return info(absl::StrCat("Field separator for CSV is \"",
                             std::string_view(&psql_csv_separator, 1), "\"."));
  }
  if (option == "border") {
    if (value) {
      psql_border = StringToInt(value);
    }
    return info(absl::StrCat("Border style is ", psql_border, "."));
  }
  if (option == "footer") {
    auto on = !psql_footer;
    if (value && !ParsePsqlBoolean(value, on)) {
      return boolean_expected();
    }
    psql_footer = on;
    return info(on ? "Default footer is on." : "Default footer is off.");
  }
  if (option == "pager") {
    auto pager = pager_mode == PagerMode::PAGER_AUTOMATIC
                   ? PagerMode::PAGER_OFF
                   : PagerMode::PAGER_AUTOMATIC;
    bool on = false;
    if (value && absl::EqualsIgnoreCase(value, "always")) {
      pager = PagerMode::PAGER_ON;
    } else if (value && ParsePsqlBoolean(value, on)) {
      pager = on ? PagerMode::PAGER_AUTOMATIC : PagerMode::PAGER_OFF;
    } else if (value) {
      return fail(absl::StrCat(
        "unrecognized value \"", value,
        "\" for \"pager\"; available values are: on, off, always"));
    }
    pager_mode = pager;
    if (pager == PagerMode::PAGER_ON && pager_command.empty()) {
      pager_command = GetSystemPager();
    }
    if (pager == PagerMode::PAGER_ON) {
      return info("Pager is always used.");
    }
    return info(pager == PagerMode::PAGER_OFF
                  ? "Pager usage is off."
                  : "Pager is used for long output.");
  }
  return fail(absl::StrCat("unknown option: ", name));
}

void ShellState::PrintPrintOptions() {
  auto on_off = [](bool on) -> std::string_view { return on ? "on" : "off"; };
  const std::string_view pager = pager_mode == PagerMode::PAGER_OFF  ? "0"
                                 : pager_mode == PagerMode::PAGER_ON ? "2"
                                                                     : "1";
  auto fieldsep_zero = IsZeroSeparator(colSeparator);
  auto recordsep_zero = IsZeroSeparator(rowSeparator);
  std::string settings;
  auto add = [&](std::string_view setting, std::string_view value) {
    absl::StrAppend(&settings, setting,
                    std::string(24 - std::min<size_t>(24, setting.size()), ' '),
                    " ", value, "\n");
  };
  add("border", absl::StrCat(psql_border));
  add("csv_fieldsep", QuoteSetting(std::string_view(&psql_csv_separator, 1)));
  add("expanded", ExpandedName(*this));
  add("fieldsep",
      QuoteSetting(fieldsep_zero ? std::string_view{} : colSeparator));
  add("fieldsep_zero", on_off(fieldsep_zero));
  add("footer", on_off(psql_footer));
  add("format", PrintFormatName(*this));
  add("null",
      QuoteSetting(mode == RenderMode::PSQL ? std::string_view{PsqlNullValue()}
                                            : nullValue));
  add("pager", pager);
  add("recordsep",
      QuoteSetting(recordsep_zero ? std::string_view{} : rowSeparator));
  add("recordsep_zero", on_off(recordsep_zero));
  add("tuples_only", on_off(!showHeader));
  PrintInfo(settings);
}

void ShellState::PrintBackslashHelp() {
  std::string help;
  help += "General\n";
  AddHelpLine(help, "\\q", "quit");
  help += "\nHelp\n";
  AddHelpLine(help, "\\?", "show help on backslash commands");
  help += "\nQuery Buffer\n";
  AddHelpLine(help, "\\g [FILE] or ;",
              "execute query (and send result to file or |pipe);");
  AddHelpLine(help, "", "\\g with no arguments is equivalent to a semicolon");
  AddHelpLine(help, "\\gx [FILE]", "as \\g, but forces expanded output mode");
  help += "\nInput/Output\n";
  AddHelpLine(help, "\\copy ...",
              "perform SQL COPY with data stream to the client host");
  AddHelpLine(help, "\\echo [-n] [STRING]",
              "write string to standard output (-n for no newline)");
  AddHelpLine(help, "\\i FILE", "execute commands from file");
  AddHelpLine(help, "\\o [FILE]", "send all query results to file or |pipe");
  help += "\nInformational\n";
  AddHelpLine(help, "\\l", "list databases");
  help += "\nFormatting\n";
  AddHelpLine(help, "\\a", "toggle between unaligned and aligned output mode");
  AddHelpLine(help, "\\pset [NAME [VALUE]]", "set table output option");
  AddHelpLine(help, "",
              "(border|csv_fieldsep|expanded|fieldsep|fieldsep_zero|");
  AddHelpLine(help, "", "footer|format|null|pager|recordsep|recordsep_zero|");
  AddHelpLine(help, "", "tuples_only)");
  AddHelpLine(
    help, "\\t [on|off]",
    absl::StrCat("show only rows (currently ", showHeader ? "off" : "on", ")"));
  AddHelpLine(help, "\\x [on|off|auto]",
              absl::StrCat("toggle expanded output (currently ",
                           ExpandedName(*this), ")"));
  help += "\nOperating System\n";
  AddHelpLine(help, "\\timing [on|off]",
              absl::StrCat("toggle timing of commands (currently ",
                           TimerEnabled() ? "on" : "off", ")"));
  help += "\nThe dot commands work as well: .help lists them.\n";
  PrintInfo(help);
}

SuccessState ShellState::CopyClientSide(const std::string& arguments) {
  ClientCopy copy;
  std::string error;
  if (!ParseClientCopy(arguments, copy, error)) {
    Print(PrintOutput::STDERR, absl::StrCat("\\copy: ", error, "\n"));
    return SuccessState::FAILURE;
  }
  FILE* stream = nullptr;
  FILE* file = nullptr;
  if (copy.target == ClientCopyTarget::FILE) {
    if (safe_mode) {
      Print(PrintOutput::STDERR, "\\copy cannot access files in -safe mode\n");
      return SuccessState::FAILURE;
    }
    auto path = duckdb::FileSystem::ExpandPath(copy.file, nullptr);
    file = fopen(path.c_str(), copy.from ? "rb" : "wb");
    if (!file) {
      Print(PrintOutput::STDERR,
            absl::StrCat(copy.file, ": ", strerror(errno), "\n"));
      return SuccessState::FAILURE;
    }
    stream = file;
  } else if (copy.target == ClientCopyTarget::PROCESS) {
    stream = copy.from ? stdin : stdout;
  }
  auto sql =
    absl::StrCat("COPY ", copy.before,
                 copy.from ? " FROM STDIN " : " TO STDOUT ", copy.after);
  if (copy.from) {
    copy_in_file = stream;
  } else {
    copy_out_file = stream;
  }
  auto result = ExecuteSQL(sql);
  copy_in_file = nullptr;
  copy_out_file = nullptr;
  if (file && fclose(file) != 0 && result == SuccessState::SUCCESS) {
    Print(PrintOutput::STDERR,
          absl::StrCat(copy.file, ": ", strerror(errno), "\n"));
    result = SuccessState::FAILURE;
  }
  if (stream == stdout) {
    fflush(stdout);
  }
  return result;
}

}  // namespace duckdb_shell
