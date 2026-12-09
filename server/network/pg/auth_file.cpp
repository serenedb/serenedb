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

#include "network/pg/auth_file.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <sys/stat.h>
#include <unistd.h>

#include <duckdb/common/error_data.hpp>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/query_context.hpp>
#include <duckdb/main/database.hpp>
#include <exception>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>

namespace sdb::network::pg {
namespace {

constexpr uint32_t kMaxDepth = 10;

duckdb::FileSystem& Fs() {
  return irs::DuckDBEngine::Instance().instance().GetInternalFileSystem();
}

bool IsBlank(char c) { return c == ' ' || c == '\t'; }

bool NextToken(std::string_view line, size_t& pos, AuthToken& token,
               bool& terminating_comma) {
  terminating_comma = false;
  while (pos < line.size() && (IsBlank(line[pos]) || line[pos] == ',')) {
    ++pos;
  }
  bool in_quote = false;
  bool was_quote = false;
  bool saw_quote = false;
  while (pos < line.size()) {
    const char c = line[pos];
    if (!in_quote && IsBlank(c)) {
      size_t peek = pos;
      while (peek < line.size() && IsBlank(line[peek])) {
        ++peek;
      }
      terminating_comma = peek < line.size() && line[peek] == ',';
      break;
    }
    if (c == '#' && !in_quote) {
      pos = line.size();
      break;
    }
    if (c == ',' && !in_quote) {
      terminating_comma = true;
      break;
    }
    if (c != '"' || was_quote) {
      token.value.push_back(c);
    }
    was_quote = in_quote && c == '"' && !was_quote;
    if (c == '"') {
      if (!saw_quote && token.value.empty()) {
        token.quoted = true;
      }
      saw_quote = true;
      in_quote = !in_quote;
    }
    ++pos;
  }
  return saw_quote || !token.value.empty();
}

struct LogicalLine {
  std::string text;
  uint32_t line_number = 0;
};

std::string_view StripCr(std::string_view line) {
  if (line.ends_with('\r')) {
    line.remove_suffix(1);
  }
  return line;
}

std::vector<LogicalLine> SpliceLines(std::string_view text) {
  std::vector<LogicalLine> out;
  uint32_t physical = 0;
  const auto take = [&] {
    const auto end = text.find('\n');
    const auto line = StripCr(text.substr(0, end));
    text.remove_prefix(end == std::string_view::npos ? text.size() : end + 1);
    ++physical;
    return line;
  };
  while (!text.empty()) {
    const auto first = take();
    auto& logical = out.emplace_back(std::string{first}, physical);
    while (logical.text.ends_with('\\') && !logical.text.ends_with("\\\\")) {
      logical.text.pop_back();
      if (text.empty()) {
        break;
      }
      logical.text.append(take());
    }
  }
  return out;
}

class Tokenizer {
 public:
  Tokenizer(std::string_view file, std::string& error) : _error{error} {
    _result.files.emplace_back(file);
  }

  bool Tokenize(std::string_view text, uint32_t file, uint32_t depth,
                std::vector<AuthFileLine>& lines) {
    for (const auto& logical : SpliceLines(text)) {
      AuthFileLine line{.file = file, .line_number = logical.line_number};
      const std::string_view view = logical.text;
      size_t pos = 0;
      while (pos < view.size()) {
        const size_t before = pos;
        AuthField field;
        if (!NextField(view, pos, line, depth, field)) {
          return false;
        }
        if (!field.empty()) {
          line.fields.push_back(std::move(field));
        }
        if (pos == before) {
          break;
        }
      }
      if (line.fields.empty()) {
        continue;
      }
      if (line.fields.size() == 2) {
        const std::string_view directive = line.fields[0][0].value;
        const std::string_view target = line.fields[1][0].value;
        if (directive == "include" || directive == "include_if_exists") {
          if (!TokenizeFile(Locate(target, line), line, depth + 1,
                            directive == "include_if_exists", lines)) {
            return false;
          }
          continue;
        }
        if (directive == "include_dir") {
          if (!IncludeDirectory(Locate(target, line), line, depth + 1, lines)) {
            return false;
          }
          continue;
        }
      }
      lines.push_back(std::move(line));
    }
    return true;
  }

  AuthFile& Result() noexcept { return _result; }

 private:
  enum class Read : uint8_t {
    Ok,
    Missing,
    Failed,
  };

  bool Fail(const AuthFileLine& line, std::string_view message) {
    _error = AuthLineError(_result, line, message);
    return false;
  }

  bool NextField(std::string_view text, size_t& pos, const AuthFileLine& line,
                 uint32_t depth, AuthField& field) {
    bool comma = false;
    do {
      AuthToken token;
      if (!NextToken(text, pos, token, comma)) {
        break;
      }
      if (!token.quoted && token.value.size() > 1 &&
          token.value.starts_with('@')) {
        if (!ExpandFile(std::string_view{token.value}.substr(1), line,
                        depth + 1, field)) {
          return false;
        }
      } else {
        field.push_back(std::move(token));
      }
    } while (comma);
    return true;
  }

  std::string Locate(std::string_view name, const AuthFileLine& line) const {
    const std::string_view from = _result.files[line.file];
    const auto slash = from.rfind('/');
    if (name.starts_with('/') || slash == std::string_view::npos) {
      return std::string{name};
    }
    return absl::StrCat(from.substr(0, slash + 1), name);
  }

  Read ReadFile(const std::string& path, const AuthFileLine& line,
                uint32_t depth, std::string& text) {
    if (depth > kMaxDepth) {
      Fail(line, absl::StrCat("could not open file \"", path,
                              "\": maximum nesting depth exceeded"));
      return Read::Failed;
    }
    try {
      if (!Fs().FileExists(path)) {
        return Read::Missing;
      }
      text = irs::ReadWhole<std::string>(duckdb::QueryContext{}, Fs(), path);
    } catch (const std::exception& e) {
      Fail(line, absl::StrCat("could not open file \"", path,
                              "\": ", duckdb::ErrorData{e}.RawMessage()));
      return Read::Failed;
    }
    return Read::Ok;
  }

  bool TokenizeFile(std::string path, const AuthFileLine& line, uint32_t depth,
                    bool missing_ok, std::vector<AuthFileLine>& lines) {
    std::string text;
    switch (ReadFile(path, line, depth, text)) {
      case Read::Ok:
        break;
      case Read::Missing:
        if (!missing_ok) {
          return Fail(line, absl::StrCat("could not open file \"", path,
                                         "\": No such file or directory"));
        }
        SDB_INFO(GENERAL, "skipping missing authentication file \"", path,
                 "\"");
        return true;
      case Read::Failed:
        return false;
    }
    const auto file = static_cast<uint32_t>(_result.files.size());
    _result.files.push_back(std::move(path));
    return Tokenize(text, file, depth, lines);
  }

  bool IncludeDirectory(const std::string& directory, const AuthFileLine& line,
                        uint32_t depth, std::vector<AuthFileLine>& lines) {
    std::vector<std::string> names;
    try {
      if (!Fs().DirectoryExists(directory) ||
          !Fs().ListFiles(directory, [&](const std::string& name, bool dir) {
            if (!dir && name.size() > 5 && !name.starts_with('.') &&
                name.ends_with(".conf")) {
              names.push_back(name);
            }
          })) {
        return Fail(
          line, absl::StrCat("could not open directory \"", directory, "\""));
      }
    } catch (const std::exception& e) {
      return Fail(line,
                  absl::StrCat("could not open directory \"", directory,
                               "\": ", duckdb::ErrorData{e}.RawMessage()));
    }
    absl::c_sort(names);
    for (const auto& name : names) {
      if (!TokenizeFile(absl::StrCat(directory, "/", name), line, depth, false,
                        lines)) {
        return false;
      }
    }
    return true;
  }

  bool ExpandFile(std::string_view name, const AuthFileLine& line,
                  uint32_t depth, AuthField& field) {
    std::vector<AuthFileLine> lines;
    if (!TokenizeFile(Locate(name, line), line, depth, false, lines)) {
      return false;
    }
    for (auto& expanded : lines) {
      for (auto& tokens : expanded.fields) {
        absl::c_move(tokens, std::back_inserter(field));
      }
    }
    return true;
  }

  AuthFile _result;
  std::string& _error;
};

}  // namespace

AuthFile TokenizeAuthFile(std::string_view text, std::string_view file,
                          std::string& error) {
  Tokenizer tokenizer{file, error};
  auto& result = tokenizer.Result();
  if (!tokenizer.Tokenize(text, 0, 0, result.lines)) {
    return {};
  }
  return std::move(result);
}

std::string AuthLineError(const AuthFile& file, const AuthFileLine& line,
                          std::string_view message) {
  if (line.file == 0) {
    return absl::StrCat("line ", line.line_number, ": ", message);
  }
  return absl::StrCat("line ", line.line_number, " of configuration file \"",
                      file.files[line.file], "\": ", message);
}

bool CompileAuthToken(AuthToken& token, std::string& error) {
  if (!token.value.starts_with('/')) {
    return true;
  }
  const std::string_view pattern = std::string_view{token.value}.substr(1);
  re2::RE2::Options options;
  options.set_log_errors(false);
  token.regex = std::make_unique<re2::RE2>(pattern, options);
  if (token.regex->ok()) {
    return true;
  }
  error = absl::StrCat("invalid regular expression \"", pattern,
                       "\": ", token.regex->error());
  return false;
}

std::string WriteAuthConfig(std::string_view what, const std::string& path,
                            std::string_view text) {
  if (path.empty()) {
    return {};
  }
  try {
    Fs().CreateDirectoriesRecursive(Fs().JoinPath(path, ".."));
    SDB_IF_FAILURE("auth_config_write_fails") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    irs::WriteWhole(Fs(), path, text, true);
  } catch (const std::exception& e) {
    return absl::StrCat("could not write ", what, " config file '", path,
                        "': ", duckdb::ErrorData{e}.RawMessage());
  }
  return {};
}

std::string ReadAuthConfig(std::string_view what, const std::string& path,
                           std::string& text) {
  text.clear();
  if (path.empty()) {
    return {};
  }
  try {
    if (!Fs().FileExists(path)) {
      return {};
    }
    struct stat status{};
    if (::stat(path.c_str(), &status) == 0 &&
        ((status.st_mode & S_IWOTH) != 0 ||
         (status.st_uid != ::geteuid() && status.st_uid != 0))) {
      return absl::StrCat(what, " config file '", path,
                          "' is owned by a user other than the server's user "
                          "and root, or every user can write it");
    }
    text = irs::ReadWhole<std::string>(duckdb::QueryContext{}, Fs(), path);
  } catch (const std::exception& e) {
    return absl::StrCat(what, " config file '", path, "' could not be read: ",
                        duckdb::ErrorData{e}.RawMessage());
  }
  return {};
}

}  // namespace sdb::network::pg
