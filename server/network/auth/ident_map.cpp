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

#include "server/network/auth/ident_map.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/log/log.hpp"

namespace sdb::network::pg::hba {
namespace {

bool ParseIdentLine(AuthFileLine& line, IdentLine& ident, std::string& error) {
  ident.line_number = line.line_number;
  ident.file = line.file;
  auto& fields = line.fields;
  for (size_t index = 0; index < 3; ++index) {
    if (index == fields.size()) {
      error = "missing entry at end of line";
      return false;
    }
    if (fields[index].size() != 1) {
      error = "multiple values in ident field";
      return false;
    }
  }
  ident.map = std::move(fields[0][0].value);
  ident.system_user = std::move(fields[1][0]);
  ident.role = std::move(fields[2][0]);
  return CompileAuthToken(ident.system_user, error) &&
         CompileAuthToken(ident.role, error);
}

bool MatchesLine(const IdentLine& line, std::string_view role,
                 std::string_view system_user, MembershipFn is_member) {
  if (!line.system_user.regex) {
    return line.system_user.value == system_user &&
           RoleMatches(line.role, role, is_member);
  }
  const auto& regex = *line.system_user.regex;
  const bool captures = regex.NumberOfCapturingGroups() > 0;
  std::string_view capture;
  if (captures ? !re2::RE2::PartialMatch(system_user, regex, &capture)
               : !re2::RE2::PartialMatch(system_user, regex)) {
    return false;
  }
  const std::string_view pattern = line.role.value;
  const auto backref = IsMemberCheck(line.role) || line.role.regex
                         ? std::string_view::npos
                         : pattern.find("\\1");
  if (backref == std::string_view::npos) {
    return RoleMatches(line.role, role, is_member);
  }
  if (!capture.data()) {
    SDB_INFO(GENERAL, "regular expression \"", regex.pattern(),
             "\" has no subexpressions as requested by backreference in \"",
             pattern, "\"");
    return false;
  }
  const auto prefix = pattern.substr(0, backref);
  const auto suffix = pattern.substr(backref + 2);
  return role.size() == prefix.size() + capture.size() + suffix.size() &&
         role.starts_with(prefix) && role.ends_with(suffix) &&
         role.substr(prefix.size(), capture.size()) == capture;
}

AuthConfig<IdentMap>& IdentConfig() {
  static AuthConfig<IdentMap> gConfig{"ident", &ParseIdent};
  return gConfig;
}

}  // namespace

IdentMap ParseIdent(std::string_view text, std::string_view file,
                    std::string& error) {
  auto tokenized = TokenizeAuthFile(text, file, error);
  if (!error.empty()) {
    return {};
  }
  IdentMap ident;
  ident.lines.reserve(tokenized.lines.size());
  for (auto& line : tokenized.lines) {
    std::string message;
    if (!ParseIdentLine(line, ident.lines.emplace_back(), message)) {
      error = AuthLineError(tokenized, line, message);
      return {};
    }
  }
  ident.files = ToUtf8(std::move(tokenized.files));
  return ident;
}

std::shared_ptr<const IdentMap> GetIdentMap() { return IdentConfig().Get(); }

std::string SetIdentFromTextString(std::string_view text) {
  return IdentConfig().Set(text);
}

std::string LoadIdentFile(std::string& text) {
  return IdentConfig().Load(text);
}

void SetIdentConfig(std::string path) {
  IdentConfig().SetPath(std::move(path));
}

bool CheckUserMap(std::string_view map, std::string_view role,
                  std::string_view system_user, MembershipFn is_member) {
  if (map.empty()) {
    if (role == system_user) {
      return true;
    }
    SDB_INFO(GENERAL, "provided user name (", role,
             ") and authenticated user name (", system_user, ") do not match");
    return false;
  }
  const auto ident = GetIdentMap();
  for (const auto& line : ident->lines) {
    if (line.map == map && MatchesLine(line, role, system_user, is_member)) {
      return true;
    }
  }
  SDB_INFO(GENERAL, "no match in usermap \"", map, "\" for user \"", role,
           "\" authenticated as \"", system_user, "\"");
  return false;
}

std::string MapRole(std::string_view map, std::string_view system_user) {
  if (map.empty()) {
    return std::string{system_user};
  }
  const auto ident = GetIdentMap();
  for (const auto& line : ident->lines) {
    if (line.map != map || IsMemberCheck(line.role) || line.role.regex ||
        IsKeyword(line.role, "all")) {
      continue;
    }
    const std::string_view pattern = line.role.value;
    if (!line.system_user.regex) {
      if (line.system_user.value == system_user) {
        return std::string{pattern};
      }
      continue;
    }
    const auto& regex = *line.system_user.regex;
    std::string_view capture;
    if (regex.NumberOfCapturingGroups() > 0
          ? !re2::RE2::PartialMatch(system_user, regex, &capture)
          : !re2::RE2::PartialMatch(system_user, regex)) {
      continue;
    }
    const auto backref = pattern.find("\\1");
    if (backref == std::string_view::npos) {
      return std::string{pattern};
    }
    if (capture.data()) {
      return absl::StrCat(pattern.substr(0, backref), capture,
                          pattern.substr(backref + 2));
    }
  }
  return {};
}

}  // namespace sdb::network::pg::hba
