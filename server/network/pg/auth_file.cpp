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
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <simdutf.h>

#include <algorithm>
#include <exception>
#include <iresearch/common/error_data.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/path.hpp>
#include <iresearch/common/query_context.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iterator>
#include <utility>

namespace sdb::network::pg {

std::string ToUtf8(std::string_view text) {
  auto valid = simdutf::validate_utf8_with_errors(text);
  if (valid.error == simdutf::error_code::SUCCESS) {
    return std::string{text};
  }
  std::string utf8;
  utf8.resize_and_overwrite(
    simdutf::utf8_length_from_latin1(text), [&](char* out, size_t) {
      auto* end = out;
      do {
        end = std::copy_n(text.data(), valid.count, end);
        end +=
          simdutf::convert_latin1_to_utf8(text.data() + valid.count, 1, end);
        text.remove_prefix(valid.count + 1);
        valid = simdutf::validate_utf8_with_errors(text);
      } while (valid.error != simdutf::error_code::SUCCESS);
      return std::copy(text.begin(), text.end(), end) - out;
    });
  return utf8;
}

namespace {

constexpr uint32_t kMaxDepth = 10;

constinit const re2::LazyRE2 kToken = {
  R"re([ \t\r,]*((?:[^ \t\r,#"]+|"(?:[^"]|"")*(?:"|$))+)(,?))re",
  re2::RE2::Latin1,
};

constinit const re2::LazyRE2 kQuoted = {
  R"re(([^"]*)"((?:[^"]|"")*)"?)re",
  re2::RE2::Latin1,
};

duckdb::FileSystem& Fs() {
  return irs::DuckDBEngine::Instance().instance().GetInternalFileSystem();
}

std::string ReadText(const std::string& path) {
  auto text = irs::ReadWhole<std::string>(duckdb::QueryContext{}, Fs(), path);
  if (simdutf::validate_utf8(text)) {
    return text;
  }
  return ToUtf8(text);
}

std::string_view StripCr(std::string_view line) {
  return line.substr(0, line.find_last_not_of('\r') + 1);
}

std::string Unquote(std::string_view raw) {
  std::string value;
  std::string_view plain;
  std::string_view quoted;
  while (re2::RE2::Consume(&raw, *kQuoted, &plain, &quoted)) {
    absl::StrAppend(&value, plain,
                    absl::StrReplaceAll(quoted, {{R"("")", R"(")"}}));
  }
  absl::StrAppend(&value, raw);
  return value;
}

class Tokenizer {
 public:
  Tokenizer(std::string_view file, std::string& error) : _error{error} {
    _paths.emplace_back(file);
    _result.files.push_back(ToUtf8(file));
  }

  bool Tokenize(std::string_view text, uint32_t file, uint32_t depth,
                std::vector<AuthFileLine>& lines) {
    const auto physical = absl::StrSplit(text, '\n');
    std::string joined;
    uint32_t number = 0;
    for (auto it = physical.begin(); it != physical.end();) {
      AuthFileLine line{.file = file, .line_number = ++number};
      auto logical = StripCr(*it++);
      if (logical.ends_with('\\')) {
        joined = logical.substr(0, logical.size() - 1);
        while (it != physical.end()) {
          ++number;
          const auto next = StripCr(*it++);
          joined.append(next);
          if (!next.ends_with('\\')) {
            break;
          }
          joined.pop_back();
        }
        logical = joined;
      }
      if (!TokenizeLine(logical, depth, line) ||
          !AddLine(std::move(line), depth, lines)) {
        return false;
      }
    }
    return true;
  }

  AuthFile& Result() noexcept { return _result; }

 private:
  bool Fail(const AuthFileLine& line, std::string_view message) {
    _error = AuthLineError(_result, line, message);
    return false;
  }

  bool TokenizeLine(std::string_view text, uint32_t depth, AuthFileLine& line) {
    AuthField field;
    std::string_view raw;
    std::string_view comma;
    while (re2::RE2::Consume(&text, *kToken, &raw, &comma)) {
      AuthToken token{.value = Unquote(raw), .quoted = raw.starts_with('"')};
      if (!token.quoted && token.value.size() > 1 &&
          token.value.starts_with('@')) {
        if (!ExpandFile(std::string_view{token.value}.substr(1), line,
                        depth + 1, field)) {
          return false;
        }
      } else {
        field.push_back(std::move(token));
      }
      if (comma.empty() && !field.empty()) {
        line.fields.push_back(std::exchange(field, {}));
      }
    }
    if (!field.empty()) {
      line.fields.push_back(std::move(field));
    }
    return true;
  }

  bool AddLine(AuthFileLine line, uint32_t depth,
               std::vector<AuthFileLine>& lines) {
    if (line.fields.empty()) {
      return true;
    }
    if (line.fields.size() == 2) {
      const std::string_view directive = line.fields[0][0].value;
      const std::string_view target = line.fields[1][0].value;
      if (directive == "include" || directive == "include_if_exists") {
        return TokenizeFile(Locate(target, line), line, depth + 1,
                            directive == "include_if_exists", lines);
      }
      if (directive == "include_dir") {
        return IncludeDirectory(target, line, depth + 1, lines);
      }
    }
    lines.push_back(std::move(line));
    return true;
  }

  std::string Locate(std::string_view name, const AuthFileLine& line) const {
    const std::string_view from = _paths[line.file];
    const auto path = duckdb::Path::FromString(name);
    if (path.IsAbsolute() || from.empty()) {
      return std::string{name};
    }
    return duckdb::Path::FromString(from).Parent().Join(path).ToString();
  }

  bool TokenizeFile(std::string path, const AuthFileLine& line, uint32_t depth,
                    bool missing_ok, std::vector<AuthFileLine>& lines) {
    if (depth > kMaxDepth) {
      return Fail(line, absl::StrCat("could not open file \"", ToUtf8(path),
                                     "\": maximum nesting depth exceeded"));
    }
    std::string text;
    try {
      if (!Fs().FileExists(path)) {
        if (!missing_ok) {
          return Fail(line, absl::StrCat("could not open file \"", ToUtf8(path),
                                         "\": No such file or directory"));
        }
        SDB_INFO(GENERAL, "skipping missing authentication file \"",
                 ToUtf8(path), "\"");
        return true;
      }
      text = ReadText(path);
    } catch (const std::exception& e) {
      return Fail(line,
                  absl::StrCat("could not open file \"", ToUtf8(path),
                               "\": ", duckdb::ErrorData{e}.RawMessage()));
    }
    const auto file = static_cast<uint32_t>(_result.files.size());
    _result.files.push_back(ToUtf8(path));
    _paths.push_back(std::move(path));
    return Tokenize(text, file, depth, lines);
  }

  bool IncludeDirectory(std::string_view name, const AuthFileLine& line,
                        uint32_t depth, std::vector<AuthFileLine>& lines) {
    if (absl::StripAsciiWhitespace(name).empty()) {
      return Fail(line, "empty configuration directory name");
    }
    const auto directory = Locate(name, line);
    std::vector<std::string> paths;
    try {
      if (!Fs().DirectoryExists(directory) ||
          !Fs().ListFiles(directory, [&](const std::string& entry, bool dir) {
            if (!dir && entry.size() > 5 && !entry.starts_with('.') &&
                entry.ends_with(".conf")) {
              paths.push_back(Fs().JoinPath(directory, entry));
            }
          })) {
        return Fail(line, absl::StrCat("could not open directory \"",
                                       ToUtf8(directory), "\""));
      }
    } catch (const std::exception& e) {
      return Fail(line,
                  absl::StrCat("could not open directory \"", ToUtf8(directory),
                               "\": ", duckdb::ErrorData{e}.RawMessage()));
    }
    absl::c_sort(paths);
    for (auto& path : paths) {
      if (!TokenizeFile(std::move(path), line, depth, false, lines)) {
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
  std::vector<std::string> _paths;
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
    Fs().CreateDirectoriesRecursive(
      duckdb::Path::FromString(path).Parent().ToString());
    SDB_IF_FAILURE("auth_config_write_fails") {
      THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
    }
    irs::WriteWhole(Fs(), path, text, true);
  } catch (const std::exception& e) {
    return absl::StrCat("could not write ", what, " config file '",
                        ToUtf8(path), "': ", duckdb::ErrorData{e}.RawMessage());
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
    text = ReadText(path);
  } catch (const std::exception& e) {
    return absl::StrCat(
      what, " config file '", ToUtf8(path),
      "' could not be read: ", duckdb::ErrorData{e}.RawMessage());
  }
  return {};
}

}  // namespace sdb::network::pg
