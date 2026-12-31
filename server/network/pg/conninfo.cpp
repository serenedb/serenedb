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

#include "server/network/pg/conninfo.hpp"

#include <absl/algorithm/container.h>
#include <absl/random/internal/pcg_engine.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <openssl/ssl.h>
#include <sys/stat.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <string>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/math/shuffle.hpp"
#include "iresearch/utils/system/whole_file.hpp"

namespace irs::pg {
namespace {

constexpr std::string_view kDefaultSocketDir = "/tmp";
constexpr std::string_view kSysConfDir = "/usr/local/pgsql/etc";
constexpr std::string_view kUriDesignator = "postgresql://";
constexpr std::string_view kShortUriDesignator = "postgres://";
constexpr size_t kScramKeyLen = 32;

constexpr ConnOption kOptions[] = {
  {.name = "service", .envvar = "PGSERVICE", .server_file = true},
  {.name = "user", .envvar = "PGUSER", .any_owner = true},
  {.name = "password",
   .envvar = "PGPASSWORD",
   .secret = true,
   .any_owner = true},
  {.name = "passfile", .envvar = "PGPASSFILE", .server_file = true},
  {.name = "channel_binding",
   .envvar = "PGCHANNELBINDING",
   .compiled = "prefer",
   .any_owner = true},
  {.name = "connect_timeout", .envvar = "PGCONNECT_TIMEOUT", .any_owner = true},
  {.name = "dbname", .envvar = "PGDATABASE", .any_owner = true},
  {.name = "host", .envvar = "PGHOST", .any_owner = true},
  {.name = "hostaddr", .envvar = "PGHOSTADDR", .any_owner = true},
  {.name = "port", .envvar = "PGPORT", .compiled = "5432", .any_owner = true},
  {.name = "client_encoding", .envvar = "PGCLIENTENCODING", .any_owner = true},
  {.name = "options", .envvar = "PGOPTIONS", .compiled = "", .any_owner = true},
  {.name = "application_name", .envvar = "PGAPPNAME", .any_owner = true},
  {.name = "fallback_application_name"},
  {.name = "keepalives", .any_owner = true},
  {.name = "keepalives_idle", .any_owner = true},
  {.name = "keepalives_interval", .any_owner = true},
  {.name = "keepalives_count", .any_owner = true},
  {.name = "tcp_user_timeout", .any_owner = true},
  {.name = "sslmode",
   .envvar = "PGSSLMODE",
   .compiled = "prefer",
   .any_owner = true},
  {.name = "sslnegotiation",
   .envvar = "PGSSLNEGOTIATION",
   .compiled = "postgres",
   .any_owner = true},
  {.name = "sslcompression",
   .envvar = "PGSSLCOMPRESSION",
   .compiled = "0",
   .any_owner = true},
  {.name = "sslcert", .envvar = "PGSSLCERT", .server_file = true},
  {.name = "sslkey", .envvar = "PGSSLKEY", .server_file = true},
  {.name = "sslcertmode", .envvar = "PGSSLCERTMODE"},
  {.name = "sslpassword", .secret = true},
  {.name = "sslrootcert", .envvar = "PGSSLROOTCERT"},
  {.name = "sslcrl", .envvar = "PGSSLCRL", .server_file = true},
  {.name = "sslcrldir", .envvar = "PGSSLCRLDIR", .server_file = true},
  {.name = "sslsni", .envvar = "PGSSLSNI", .compiled = "1", .any_owner = true},
  {.name = "requirepeer", .envvar = "PGREQUIREPEER"},
  {.name = "require_auth", .envvar = "PGREQUIREAUTH"},
  {.name = "min_protocol_version",
   .envvar = "PGMINPROTOCOLVERSION",
   .any_owner = true},
  {.name = "max_protocol_version",
   .envvar = "PGMAXPROTOCOLVERSION",
   .any_owner = true},
  {.name = "ssl_min_protocol_version",
   .envvar = "PGSSLMINPROTOCOLVERSION",
   .compiled = "TLSv1.2",
   .any_owner = true},
  {.name = "ssl_max_protocol_version",
   .envvar = "PGSSLMAXPROTOCOLVERSION",
   .any_owner = true},
  {.name = "gssencmode", .envvar = "PGGSSENCMODE", .compiled = "disable"},
  {.name = "krbsrvname", .envvar = "PGKRBSRVNAME", .compiled = "postgres"},
  {.name = "gsslib", .envvar = "PGGSSLIB"},
  {.name = "gssdelegation", .envvar = "PGGSSDELEGATION", .compiled = "0"},
  {.name = "replication"},
  {.name = "target_session_attrs",
   .envvar = "PGTARGETSESSIONATTRS",
   .compiled = "any",
   .any_owner = true},
  {.name = "load_balance_hosts",
   .envvar = "PGLOADBALANCEHOSTS",
   .compiled = "disable",
   .any_owner = true},
  {.name = "scram_client_key", .secret = true},
  {.name = "scram_server_key", .secret = true},
  {.name = "oauth_issuer"},
  {.name = "oauth_client_id"},
  {.name = "oauth_client_secret", .secret = true},
  {.name = "oauth_scope"},
  {.name = "sslkeylogfile", .server_file = true},
};

using Values = std::array<std::optional<std::string>, std::size(kOptions)>;

[[noreturn]] void InvalidConnInfo(std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(reason));
}

[[noreturn]] void InvalidValue(std::string_view keyword,
                               std::string_view value) {
  InvalidConnInfo(absl::StrCat("invalid ", keyword, " value: \"", value, "\""));
}

std::optional<size_t> FindKeyword(std::string_view name) {
  for (size_t i = 0; i != std::size(kOptions); ++i) {
    if (kOptions[i].name == name) {
      return i;
    }
  }
  return std::nullopt;
}

size_t KeywordIndex(std::string_view name) { return *FindKeyword(name); }

bool IsSpace(char c) { return absl::ascii_isspace(static_cast<uint8_t>(c)); }

void Store(Values& values, std::string_view keyword, std::string value,
           bool uri_parameter = false) {
  if (keyword == "requiressl") {
    keyword = "sslmode";
    value = value.starts_with('1') ? "require" : "prefer";
  }
  const auto index = FindKeyword(keyword);
  if (!index) {
    InvalidConnInfo(
      uri_parameter
        ? absl::StrCat("invalid URI query parameter: \"", keyword, "\"")
        : absl::StrCat("invalid connection option \"", keyword, "\""));
  }
  values[*index] = std::move(value);
}

std::string UriDecode(std::string_view text) {
  std::string result;
  result.reserve(text.size());
  size_t i = 0;
  while (i != text.size() && text[i] == ' ') {
    ++i;
  }
  for (; i != text.size() && text[i] != ' '; ++i) {
    if (text[i] != '%') {
      result += text[i];
      continue;
    }
    const auto digits = text.substr(i + 1, 2);
    if (digits.size() != 2 || !absl::IsHexDigit(digits[0]) ||
        !absl::IsHexDigit(digits[1])) {
      InvalidConnInfo(
        absl::StrCat("invalid percent-encoded token: \"", text, "\""));
    }
    const auto c = static_cast<char>(absl::HexDigitValue(digits[0]) << 4 |
                                     absl::HexDigitValue(digits[1]));
    if (c == '\0') {
      InvalidConnInfo(absl::StrCat(
        "forbidden value %00 in percent-encoded value: \"", text, "\""));
    }
    result += c;
    i += 2;
  }
  while (i != text.size() && text[i] == ' ') {
    ++i;
  }
  if (i != text.size()) {
    InvalidConnInfo(
      absl::StrCat("unexpected spaces found in \"", text,
                   "\", use percent-encoded spaces (%20) instead"));
  }
  return result;
}

void ParseUriParameters(std::string_view params, Values& values) {
  while (!params.empty()) {
    const auto end = params.find('&');
    const auto parameter = params.substr(0, end);
    params = end == std::string_view::npos ? std::string_view{}
                                           : params.substr(end + 1);
    const auto separator = parameter.find('=');
    if (separator == std::string_view::npos) {
      InvalidConnInfo(absl::StrCat(
        "missing key/value separator \"=\" in URI query parameter: \"",
        parameter, "\""));
    }
    const auto raw_keyword = parameter.substr(0, separator);
    const auto raw_value = parameter.substr(separator + 1);
    if (raw_value.contains('=')) {
      InvalidConnInfo(absl::StrCat(
        "extra key/value separator \"=\" in URI query parameter: \"",
        raw_keyword, "\""));
    }
    auto keyword = UriDecode(raw_keyword);
    auto value = UriDecode(raw_value);
    if (keyword == "ssl" && value == "true") {
      keyword = "sslmode";
      value = "require";
    }
    Store(values, keyword, std::move(value), true);
  }
}

void ParseUri(std::string_view uri, size_t prefix, Values& values) {
  const auto size = uri.size();
  size_t p = prefix;
  const auto at = uri.find_first_of("@/", prefix);
  if (at != std::string_view::npos && uri[at] == '@') {
    const auto user_end = uri.find_first_of(":@", prefix);
    const auto user = uri.substr(prefix, user_end - prefix);
    if (!user.empty()) {
      values[KeywordIndex("user")] = UriDecode(user);
    }
    if (uri[user_end] == ':') {
      const auto password = uri.substr(user_end + 1, at - user_end - 1);
      if (!password.empty()) {
        values[KeywordIndex("password")] = UriDecode(password);
      }
    }
    p = at + 1;
  }
  std::string hosts;
  std::string ports;
  char terminator = '\0';
  for (;;) {
    if (p != size && uri[p] == '[') {
      const auto begin = ++p;
      while (p != size && uri[p] != ']') {
        ++p;
      }
      if (p == size) {
        InvalidConnInfo(absl::StrCat(
          "end of string reached when looking for matching \"]\" in IPv6 "
          "host address in URI: \"",
          uri, "\""));
      }
      if (p == begin) {
        InvalidConnInfo(absl::StrCat(
          "IPv6 host address may not be empty in URI: \"", uri, "\""));
      }
      hosts.append(uri.substr(begin, p - begin));
      ++p;
      if (p != size && uri[p] != ':' && uri[p] != '/' && uri[p] != '?' &&
          uri[p] != ',') {
        InvalidConnInfo(absl::StrCat(
          "unexpected character \"", uri.substr(p, 1), "\" at position ", p + 1,
          " in URI (expected \":\" or \"/\"): \"", uri, "\""));
      }
    } else {
      const auto begin = p;
      while (p != size && uri[p] != ':' && uri[p] != '/' && uri[p] != '?' &&
             uri[p] != ',') {
        ++p;
      }
      hosts.append(uri.substr(begin, p - begin));
    }
    terminator = p == size ? '\0' : uri[p];
    if (terminator == ':') {
      const auto begin = ++p;
      while (p != size && uri[p] != '/' && uri[p] != '?' && uri[p] != ',') {
        ++p;
      }
      ports.append(uri.substr(begin, p - begin));
      terminator = p == size ? '\0' : uri[p];
    }
    if (terminator != ',') {
      break;
    }
    ++p;
    hosts += ',';
    ports += ',';
  }
  if (!hosts.empty()) {
    values[KeywordIndex("host")] = UriDecode(hosts);
  }
  if (!ports.empty()) {
    values[KeywordIndex("port")] = UriDecode(ports);
  }
  if (terminator != '\0' && terminator != '?') {
    const auto begin = ++p;
    while (p != size && uri[p] != '?') {
      ++p;
    }
    const auto dbname = uri.substr(begin, p - begin);
    if (!dbname.empty()) {
      values[KeywordIndex("dbname")] = UriDecode(dbname);
    }
    terminator = p == size ? '\0' : uri[p];
  }
  if (terminator != '\0') {
    ParseUriParameters(uri.substr(p + 1), values);
  }
}

size_t UriPrefix(std::string_view conninfo) {
  if (conninfo.starts_with(kUriDesignator)) {
    return kUriDesignator.size();
  }
  if (conninfo.starts_with(kShortUriDesignator)) {
    return kShortUriDesignator.size();
  }
  return 0;
}

Values ParseValues(std::string_view conninfo) {
  conninfo = conninfo.substr(0, conninfo.find('\0'));
  Values values;
  if (const auto prefix = UriPrefix(conninfo)) {
    ParseUri(conninfo, prefix, values);
  } else {
    ParseKeywordValues(conninfo, [&](std::string_view name, std::string value) {
      Store(values, name, std::move(value));
    });
  }
  return values;
}

bool ParseServiceFile(const std::string& path, std::string_view service,
                      Values& values) {
  const auto content = ReadFile(path);
  if (!content) {
    InvalidConnInfo(absl::StrCat("service file \"", path, "\" not found"));
  }
  bool found = false;
  int number = 0;
  for (const std::string_view line : absl::StrSplit(*content, '\n')) {
    ++number;
    const auto text = absl::StripAsciiWhitespace(line);
    if (text.empty() || text.front() == '#') {
      continue;
    }
    if (text.front() == '[') {
      if (found) {
        return true;
      }
      found = text.size() > service.size() + 1 &&
              text.substr(1, service.size()) == service &&
              text[service.size() + 1] == ']';
      continue;
    }
    if (!found) {
      continue;
    }
    const auto separator = text.find('=');
    if (separator == std::string_view::npos) {
      InvalidConnInfo(absl::StrCat("syntax error in service file \"", path,
                                   "\", line ", number));
    }
    const auto key = text.substr(0, separator);
    if (key == "service") {
      InvalidConnInfo(absl::StrCat(
        "nested service specifications not supported in service file \"", path,
        "\", line ", number));
    }
    const auto index = FindKeyword(key);
    if (!index) {
      InvalidConnInfo(absl::StrCat("syntax error in service file \"", path,
                                   "\", line ", number));
    }
    if (!values[*index]) {
      values[*index] = text.substr(separator + 1);
    }
  }
  return found;
}

void ApplyService(Values& values, bool use_defaults) {
  std::string service;
  if (const auto& named = values[KeywordIndex("service")]) {
    service = *named;
  } else if (const char* env = std::getenv("PGSERVICE"); env && use_defaults) {
    service = env;
  } else {
    return;
  }
  std::string user_file;
  if (const char* env = std::getenv("PGSERVICEFILE")) {
    user_file = env;
  } else if (auto path = HomeFile(".pg_service.conf"); FileExists(path)) {
    user_file = std::move(path);
  }
  if (!user_file.empty() && ParseServiceFile(user_file, service, values)) {
    return;
  }
  const char* sysconf = std::getenv("PGSYSCONFDIR");
  const auto system_file = absl::StrCat(
    sysconf ? std::string_view{sysconf} : kSysConfDir, "/pg_service.conf");
  if (FileExists(system_file) &&
      ParseServiceFile(system_file, service, values)) {
    return;
  }
  InvalidConnInfo(
    absl::StrCat("definition of service \"", service, "\" not found"));
}

void ApplyDefaults(Values& values, bool use_defaults) {
  ApplyService(values, use_defaults);
  bool sslmode_default = false;
  for (size_t i = 0; i != std::size(kOptions); ++i) {
    auto& value = values[i];
    if (value) {
      continue;
    }
    const auto& keyword = kOptions[i];
    if (use_defaults && keyword.envvar) {
      if (const char* env = std::getenv(keyword.envvar)) {
        value = env;
        continue;
      }
    }
    if (keyword.name == "sslmode") {
      if (const char* env = std::getenv("PGREQUIRESSL");
          use_defaults && env && env[0] == '1') {
        value = "require";
        continue;
      }
      sslmode_default = true;
    }
    if (keyword.compiled) {
      value = keyword.compiled;
    }
  }
  if (sslmode_default && values[KeywordIndex("sslrootcert")] == "system") {
    values[KeywordIndex("sslmode")] = "verify-full";
  }
}

std::string_view Get(const Values& values, std::string_view keyword) {
  const auto& value = values[KeywordIndex(keyword)];
  return value ? std::string_view{*value} : std::string_view{};
}

bool IsSet(const Values& values, std::string_view keyword) {
  return values[KeywordIndex(keyword)].has_value();
}

SslMode ParseSslMode(std::string_view value) {
  if (const auto mode = magic_enum::enum_cast<SslMode>(value)) {
    return *mode;
  }
  InvalidValue("sslmode", value);
}

SessionAttrs ParseSessionAttrs(std::string_view value) {
  if (value == "any") {
    return SessionAttrs::Any;
  }
  if (value == "read-write") {
    return SessionAttrs::ReadWrite;
  }
  if (value == "read-only") {
    return SessionAttrs::ReadOnly;
  }
  if (value == "primary") {
    return SessionAttrs::Primary;
  }
  if (value == "standby") {
    return SessionAttrs::Standby;
  }
  if (value == "prefer-standby") {
    return SessionAttrs::PreferStandby;
  }
  InvalidValue("target_session_attrs", value);
}

ChannelBinding ParseChannelBinding(std::string_view value) {
  if (value == "disable") {
    return ChannelBinding::Disable;
  }
  if (value == "prefer") {
    return ChannelBinding::Prefer;
  }
  if (value == "require") {
    return ChannelBinding::Require;
  }
  InvalidValue("channel_binding", value);
}

SslCertMode ParseSslCertMode(std::string_view value) {
  if (value == "disable") {
    return SslCertMode::Disable;
  }
  if (value == "allow") {
    return SslCertMode::Allow;
  }
  if (value == "require") {
    return SslCertMode::Require;
  }
  InvalidValue("sslcertmode", value);
}

bool ParseLoadBalance(std::string_view value) {
  if (value == "disable") {
    return false;
  }
  if (value == "random") {
    return true;
  }
  InvalidValue("load_balance_hosts", value);
}

int32_t ParseTlsVersion(std::string_view keyword, std::string_view value) {
  if (value.empty()) {
    return 0;
  }
  constexpr std::pair<std::string_view, int32_t> kVersions[] = {
    {"TLSv1", TLS1_VERSION},
    {"TLSv1.1", TLS1_1_VERSION},
    {"TLSv1.2", TLS1_2_VERSION},
    {"TLSv1.3", TLS1_3_VERSION},
  };
  for (const auto& [name, version] : kVersions) {
    if (absl::EqualsIgnoreCase(value, name)) {
      return version;
    }
  }
  InvalidConnInfo(
    absl::StrCat("invalid \"", keyword, "\" value: \"", value, "\""));
}

uint32_t ParseProtocolVersion(std::string_view keyword,
                              std::string_view value) {
  if (value == "latest" || value == "3.2") {
    return kProtocol32;
  }
  if (value == "3.0") {
    return kProtocol30;
  }
  InvalidValue(keyword, value);
}

int32_t ParseInt(std::string_view keyword, std::string_view value) {
  int32_t result = 0;
  if (!absl::SimpleAtoi(absl::StripAsciiWhitespace(value), &result)) {
    InvalidConnInfo(absl::StrCat("invalid integer value \"", value,
                                 "\" for connection option \"", keyword, "\""));
  }
  return result;
}

std::string ParseScramKey(std::string_view value, std::string_view what) {
  std::string key;
  if (!absl::Base64Unescape(value, &key)) {
    InvalidConnInfo(absl::StrCat("invalid SCRAM ", what, " key"));
  }
  if (key.size() != kScramKeyLen) {
    InvalidConnInfo(
      absl::StrCat("invalid SCRAM ", what, " key length: ", key.size()));
  }
  return key;
}

RequireAuth ParseRequireAuth(std::string_view value) {
  constexpr uint32_t kSaslBits = (uint32_t{1} << kAuthSasl) |
                                 (uint32_t{1} << kAuthSaslContinue) |
                                 (uint32_t{1} << kAuthSaslFinal);
  constexpr uint32_t kKnownBits =
    kSaslBits | (uint32_t{1} << kAuthPassword) | (uint32_t{1} << kAuthMd5) |
    (uint32_t{1} << kAuthGss) | (uint32_t{1} << kAuthGssContinue) |
    (uint32_t{1} << kAuthSspi);
  RequireAuth result;
  result.text = value;
  result.required = true;
  result.methods = 0;
  result.scram = false;
  result.oauth = false;
  bool negated = false;
  bool first = true;
  for (const auto part : absl::StrSplit(value, ',')) {
    auto method = part;
    if (method.starts_with('!')) {
      if (first) {
        result.required = false;
        result.methods = kKnownBits;
        result.scram = true;
        result.oauth = true;
      } else if (!negated) {
        InvalidConnInfo(
          absl::StrCat("negative require_auth method \"", method,
                       "\" cannot be mixed with non-negative methods"));
      }
      negated = true;
      method.remove_prefix(1);
    } else if (negated) {
      InvalidConnInfo(absl::StrCat("require_auth method \"", method,
                                   "\" cannot be mixed with negative methods"));
    }
    first = false;
    const auto duplicate = [&] {
      InvalidConnInfo(absl::StrCat("require_auth method \"", part,
                                   "\" is specified more than once"));
    };
    uint32_t bits = 0;
    bool* mechanism = nullptr;
    if (method == "password") {
      bits = uint32_t{1} << kAuthPassword;
    } else if (method == "md5") {
      bits = uint32_t{1} << kAuthMd5;
    } else if (method == "gss") {
      bits = (uint32_t{1} << kAuthGss) | (uint32_t{1} << kAuthGssContinue);
    } else if (method == "sspi") {
      bits = (uint32_t{1} << kAuthSspi) | (uint32_t{1} << kAuthGssContinue);
    } else if (method == "scram-sha-256") {
      mechanism = &result.scram;
    } else if (method == "oauth") {
      mechanism = &result.oauth;
    } else if (method == "none") {
      if (negated == result.required) {
        duplicate();
      }
      result.required = negated;
      continue;
    } else {
      InvalidValue("require_auth", method);
    }
    if (mechanism) {
      if (*mechanism == !negated) {
        duplicate();
      }
      *mechanism = !negated;
    } else if (negated) {
      if ((result.methods & bits) == 0) {
        duplicate();
      }
      result.methods &= ~bits;
    } else {
      if ((result.methods & bits) == bits) {
        duplicate();
      }
      result.methods |= bits;
    }
  }
  const bool sasl = result.scram || result.oauth;
  if (!negated && sasl) {
    result.methods |= kSaslBits;
  } else if (negated && !sasl) {
    result.methods &= ~kSaslBits;
  }
  return result;
}

std::vector<std::string_view> SplitList(std::string_view value) {
  if (value.empty()) {
    return {};
  }
  return absl::StrSplit(value, ',');
}

void CheckPort(std::string_view port) {
  int32_t number = 0;
  if (!absl::SimpleAtoi(port, &number)) {
    InvalidConnInfo(absl::StrCat("invalid integer value \"", port,
                                 "\" for connection option \"port\""));
  }
  if (number < 1 || number > 65535) {
    InvalidConnInfo(absl::StrCat("invalid port number: \"", port, "\""));
  }
}

std::vector<ConnHost> ParseHosts(const Values& values) {
  const auto host_list = SplitList(Get(values, "host"));
  const auto hostaddr_list = SplitList(Get(values, "hostaddr"));
  const auto port_list = SplitList(Get(values, "port"));
  const auto count = !hostaddr_list.empty() ? hostaddr_list.size()
                     : !host_list.empty()   ? host_list.size()
                                            : size_t{1};
  if (!host_list.empty() && host_list.size() != count) {
    InvalidConnInfo(absl::StrCat("could not match ", host_list.size(),
                                 " host names to ", count, " hostaddr values"));
  }
  if (port_list.size() > 1 && port_list.size() != count) {
    InvalidConnInfo(absl::StrCat("could not match ", port_list.size(),
                                 " port numbers to ", count, " hosts"));
  }
  std::vector<ConnHost> hosts;
  hosts.reserve(count);
  for (size_t i = 0; i != count; ++i) {
    auto& host = hosts.emplace_back();
    host.host = i < host_list.size() ? host_list[i] : std::string_view{};
    host.hostaddr =
      i < hostaddr_list.size() ? hostaddr_list[i] : std::string_view{};
    host.port = port_list.empty()       ? std::string_view{}
                : port_list.size() == 1 ? port_list.front()
                                        : port_list[i];
    if (host.host.empty() && host.hostaddr.empty()) {
      host.host = kDefaultSocketDir;
    }
    if (host.port.empty()) {
      host.port = "5432";
    }
    CheckPort(host.port);
  }
  return hosts;
}

std::string DefaultSslFile(std::string_view name) {
  auto path = HomeFile(absl::StrCat(".postgresql/", name));
  return FileExists(path) ? path : std::string{};
}

std::optional<std::string_view> MatchPassField(std::string_view& line,
                                               std::string_view token) {
  if (line.starts_with("*:")) {
    line.remove_prefix(2);
    return line;
  }
  size_t i = 0;
  size_t matched = 0;
  while (i < line.size() && line[i] != ':') {
    char c = line[i];
    if (c == '\\' && i + 1 < line.size()) {
      c = line[++i];
    }
    if (matched >= token.size() || token[matched] != c) {
      return std::nullopt;
    }
    ++matched;
    ++i;
  }
  if (i == line.size() || matched != token.size()) {
    return std::nullopt;
  }
  line.remove_prefix(i + 1);
  return line;
}

}  // namespace

std::span<const ConnOption> ConnOptions() noexcept { return kOptions; }

std::string HomeFile(std::string_view name) {
  const char* home = std::getenv("HOME");
  if (!home || *home == '\0') {
    return {};
  }
  return absl::StrCat(home, "/", name);
}

bool FileExists(const std::string& path) {
  std::error_code ec;
  return !path.empty() && std::filesystem::exists(path, ec);
}

bool NamesServerFiles(std::string_view conninfo) {
  Values values;
  try {
    values = ParseValues(conninfo);
  } catch (const irs::SqlError&) {
    return false;
  }
  if (const auto& root = values[KeywordIndex("sslrootcert")];
      root && *root != "system") {
    return true;
  }
  return absl::c_any_of(kOptions, [&](const ConnOption& option) {
    return option.server_file && IsSet(values, option.name);
  });
}

void ParseKeywordValues(
  std::string_view text,
  absl::FunctionRef<void(std::string_view name, std::string value)> store) {
  size_t i = 0;
  const auto size = text.size();
  while (i != size) {
    if (IsSpace(text[i])) {
      ++i;
      continue;
    }
    const auto begin = i;
    while (i != size && text[i] != '=' && !IsSpace(text[i])) {
      ++i;
    }
    const auto name = text.substr(begin, i - begin);
    while (i != size && IsSpace(text[i])) {
      ++i;
    }
    if (i == size || text[i] != '=') {
      InvalidConnInfo(absl::StrCat("missing \"=\" after \"", name,
                                   "\" in connection info string"));
    }
    ++i;
    while (i != size && IsSpace(text[i])) {
      ++i;
    }
    std::string value;
    if (i != size && text[i] == '\'') {
      ++i;
      for (;;) {
        if (i == size) {
          InvalidConnInfo(
            "unterminated quoted string in connection info string");
        }
        if (text[i] == '\\') {
          if (++i != size) {
            value += text[i++];
          }
          continue;
        }
        if (text[i] == '\'') {
          ++i;
          break;
        }
        value += text[i++];
      }
    } else {
      while (i != size && !IsSpace(text[i])) {
        if (text[i] == '\\') {
          if (++i != size) {
            value += text[i++];
          }
        } else {
          value += text[i++];
        }
      }
    }
    store(name, std::move(value));
  }
}

std::vector<ConnInfoValue> ConnInfoValues(std::string_view conninfo) {
  auto values = ParseValues(conninfo);
  std::vector<ConnInfoValue> named;
  named.reserve(static_cast<size_t>(absl::c_count_if(
    values, [](const auto& value) { return static_cast<bool>(value); })));
  for (size_t i = 0; i != values.size(); ++i) {
    if (values[i]) {
      named.emplace_back(kOptions[i].name, std::move(*values[i]));
    }
  }
  return named;
}

std::string WithoutSecrets(std::string_view conninfo) {
  const auto values = ParseValues(conninfo);
  std::string text;
  bool left_out = false;
  for (size_t i = 0; i != values.size(); ++i) {
    if (!values[i]) {
      continue;
    }
    if (kOptions[i].secret) {
      left_out = true;
      continue;
    }
    const auto& value = *values[i];
    const bool plain = !value.empty() && absl::c_none_of(value, [](char c) {
      return IsSpace(c) || c == '\'' || c == '\\';
    });
    absl::StrAppend(&text, text.empty() ? "" : " ", kOptions[i].name, "=",
                    plain ? "" : "'",
                    absl::StrReplaceAll(value, {{"\\", "\\\\"}, {"'", "\\'"}}),
                    plain ? "" : "'");
  }
  return left_out ? text : std::string{conninfo};
}

ConnInfo ParseConnInfo(std::string_view conninfo, bool use_defaults) {
  return ParseConnInfo(ConnInfoValues(conninfo), use_defaults);
}

ConnInfo ParseConnInfo(std::span<const ConnInfoValue> given,
                       bool use_defaults) {
  Values values;
  for (const auto& [name, value] : given) {
    Store(values, name, value);
  }
  ApplyDefaults(values, use_defaults);
  ConnInfo info;
  info.user = Get(values, "user");
  info.password = Get(values, "password");
  info.dbname = Get(values, "dbname");
  info.application_name = Get(values, "application_name");
  info.fallback_application_name = Get(values, "fallback_application_name");
  info.options = Get(values, "options");
  info.client_encoding = Get(values, "client_encoding");
  if (info.client_encoding == "auto") {
    info.client_encoding = "UTF8";
  }
  info.replication = Get(values, "replication");
  info.sslmode = ParseSslMode(Get(values, "sslmode"));
  if (const auto negotiation = Get(values, "sslnegotiation");
      negotiation == "direct") {
    if (info.sslmode != SslMode::Require && info.sslmode != SslMode::VerifyCa &&
        info.sslmode != SslMode::VerifyFull) {
      InvalidConnInfo(absl::StrCat(
        "weak sslmode \"", magic_enum::enum_name(info.sslmode),
        "\" may not be used with sslnegotiation=direct (use \"require\", "
        "\"verify-ca\", or \"verify-full\")"));
    }
    info.sslnegotiation = SslNegotiation::Direct;
  } else if (negotiation != "postgres") {
    InvalidValue("sslnegotiation", negotiation);
  }
  if (IsSet(values, "sslcertmode")) {
    info.sslcertmode = ParseSslCertMode(Get(values, "sslcertmode"));
  }
  info.sslrootcert = Get(values, "sslrootcert");
  info.sslcert = Get(values, "sslcert");
  info.sslkey = Get(values, "sslkey");
  info.sslpassword = Get(values, "sslpassword");
  info.sslcrl = Get(values, "sslcrl");
  info.sslcrldir = Get(values, "sslcrldir");
  info.sslsni = Get(values, "sslsni").starts_with('1');
  info.ssl_min_protocol_version = ParseTlsVersion(
    "ssl_min_protocol_version", Get(values, "ssl_min_protocol_version"));
  info.ssl_max_protocol_version = ParseTlsVersion(
    "ssl_max_protocol_version", Get(values, "ssl_max_protocol_version"));
  if (info.ssl_min_protocol_version != 0 &&
      info.ssl_max_protocol_version != 0 &&
      info.ssl_min_protocol_version > info.ssl_max_protocol_version) {
    InvalidConnInfo("invalid SSL protocol version range");
  }
  if (use_defaults) {
    if (info.sslcert.empty()) {
      info.sslcert = DefaultSslFile("postgresql.crt");
    }
    if (info.sslkey.empty() && !info.sslcert.empty()) {
      info.sslkey = DefaultSslFile("postgresql.key");
    }
    if (info.sslcrl.empty() && info.sslcrldir.empty()) {
      info.sslcrl = DefaultSslFile("root.crl");
    }
  }
  if (const auto gss = Get(values, "gssencmode"); gss == "require") {
    InvalidConnInfo(
      "gssencmode value \"require\" invalid when GSSAPI support is not "
      "compiled in");
  } else if (gss != "disable" && gss != "prefer") {
    InvalidValue("gssencmode", gss);
  }
  info.passfile = Get(values, "passfile");
  if (info.passfile.empty() && use_defaults) {
    info.passfile = HomeFile(".pgpass");
  }
  info.requirepeer = Get(values, "requirepeer");
  info.channel_binding = ParseChannelBinding(Get(values, "channel_binding"));
  if (const auto require = Get(values, "require_auth"); !require.empty()) {
    info.require_auth = ParseRequireAuth(require);
  }
  info.target_session_attrs =
    ParseSessionAttrs(Get(values, "target_session_attrs"));
  info.load_balance_hosts = ParseLoadBalance(Get(values, "load_balance_hosts"));
  if (const auto timeout = Get(values, "connect_timeout"); !timeout.empty()) {
    const auto seconds = ParseInt("connect_timeout", timeout);
    info.connect_timeout = std::chrono::seconds{seconds <= 0   ? 0
                                                : seconds == 1 ? 2
                                                               : seconds};
  }
  if (const auto keepalives = Get(values, "keepalives"); !keepalives.empty()) {
    info.keepalives = ParseInt("keepalives", keepalives) != 0;
  }
  const auto positive = [&](std::string_view keyword) {
    const auto value = Get(values, keyword);
    return value.empty() ? 0 : std::max(ParseInt(keyword, value), 0);
  };
  info.keepalives_idle = positive("keepalives_idle");
  info.keepalives_interval = positive("keepalives_interval");
  info.keepalives_count = positive("keepalives_count");
  info.tcp_user_timeout = positive("tcp_user_timeout");
  if (const auto min = Get(values, "min_protocol_version"); !min.empty()) {
    info.min_protocol_version =
      ParseProtocolVersion("min_protocol_version", min);
  }
  if (const auto max = Get(values, "max_protocol_version"); !max.empty()) {
    info.max_protocol_version =
      ParseProtocolVersion("max_protocol_version", max);
  } else {
    info.max_protocol_version =
      info.min_protocol_version > kProtocol30 ? kProtocol32 : kProtocol30;
  }
  if (info.min_protocol_version > info.max_protocol_version) {
    InvalidConnInfo(
      "\"min_protocol_version\" is greater than \"max_protocol_version\"");
  }
  if (const auto key = Get(values, "scram_client_key"); !key.empty()) {
    info.scram_client_key = ParseScramKey(key, "client");
  }
  if (const auto key = Get(values, "scram_server_key"); !key.empty()) {
    info.scram_server_key = ParseScramKey(key, "server");
  }
  info.hosts = ParseHosts(values);
  return info;
}

void ArrangeHosts(ConnInfo& conninfo, uint64_t seed, bool any_session) {
  if (conninfo.load_balance_hosts) {
    absl::random_internal::pcg32_oneseq_engine rng{seed};
    irs::Shuffle<size_t>(conninfo.hosts, rng);
  }
  if (any_session &&
      conninfo.target_session_attrs == SessionAttrs::PreferStandby) {
    conninfo.target_session_attrs = SessionAttrs::Any;
  }
}

std::span<const Encryption> EncryptionOrder(const ConnInfo& conninfo,
                                            const ConnHost& host) {
  static constexpr std::array kPlain{Encryption::Plain};
  static constexpr std::array kTls{Encryption::Tls};
  static constexpr std::array kPlainThenTls{Encryption::Plain, Encryption::Tls};
  static constexpr std::array kTlsThenPlain{Encryption::Tls, Encryption::Plain};
  if (host.IsUnixSocket()) {
    return kPlain;
  }
  switch (conninfo.sslmode) {
    case SslMode::Disable:
      return kPlain;
    case SslMode::Allow:
      return kPlainThenTls;
    case SslMode::Prefer:
      return kTlsThenPlain;
    case SslMode::Require:
    case SslMode::VerifyCa:
    case SslMode::VerifyFull:
      return kTls;
  }
  return kTls;
}

std::string PasswordFromFile(const ConnInfo& conninfo, const ConnHost& host) {
  const auto& user = conninfo.user;
  const auto& dbname = conninfo.dbname.empty() ? user : conninfo.dbname;
  if (conninfo.passfile.empty() || user.empty() || dbname.empty()) {
    return {};
  }
  std::string_view hostname = host.host.empty() ? host.hostaddr : host.host;
  if (hostname.empty() || host.IsUnixSocket()) {
    hostname = "localhost";
  }
  struct stat status{};
  if (::stat(conninfo.passfile.c_str(), &status) != 0) {
    return {};
  }
  if (!S_ISREG(status.st_mode)) {
    SDB_WARN(GENERAL, "password file \"", conninfo.passfile,
             "\" is not a plain file");
    return {};
  }
  if ((status.st_mode & (S_IRWXG | S_IRWXO)) != 0) {
    SDB_WARN(GENERAL, "password file \"", conninfo.passfile,
             "\" has group or world access; permissions should be u=rw "
             "(0600) or less");
    return {};
  }
  const auto content = ReadFile(conninfo.passfile).value_or("");
  for (const std::string_view line : absl::StrSplit(content, '\n')) {
    auto rest = absl::StripTrailingAsciiWhitespace(line);
    if (rest.empty() || rest.front() == '#') {
      continue;
    }
    if (!MatchPassField(rest, hostname) || !MatchPassField(rest, host.port) ||
        !MatchPassField(rest, dbname) || !MatchPassField(rest, user)) {
      continue;
    }
    std::string password;
    password.reserve(rest.size());
    for (size_t i = 0; i < rest.size() && rest[i] != ':'; ++i) {
      if (rest[i] == '\\' && i + 1 < rest.size()) {
        ++i;
      }
      password.push_back(rest[i]);
    }
    return password;
  }
  return {};
}

}  // namespace irs::pg
