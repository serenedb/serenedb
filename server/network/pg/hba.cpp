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

#include "network/pg/hba.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <arpa/inet.h>
#include <fast_float/fast_float.h>
#include <ifaddrs.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <cstring>
#include <duckdb/common/string_util.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/log.hpp>
#include <iresearch/utils/static_strings.hpp>
#include <iterator>
#include <magic_enum/magic_enum.hpp>

namespace sdb::network::pg::hba {
namespace {

bool PtonAny(std::string_view text, int& family, std::array<uint8_t, 16>& out) {
  std::array<char, INET6_ADDRSTRLEN> buffer;
  if (text.size() >= buffer.size()) {
    return false;
  }
  buffer[text.copy(buffer.data(), text.size())] = '\0';
  const int af = text.contains(':') ? AF_INET6 : AF_INET;
  if (inet_pton(af, buffer.data(), out.data()) != 1) {
    return false;
  }
  family = af;
  return true;
}

uint32_t FamilyWidth(int family) { return family == AF_INET6 ? 128 : 32; }

void MaskFromPrefix(uint32_t prefix, std::array<uint8_t, 16>& mask) {
  mask.fill(0);
  for (uint32_t bit = 0; bit < prefix; ++bit) {
    mask[bit / 8] |= static_cast<uint8_t>(0x80u >> (bit % 8));
  }
}

std::string_view ConnTypeName(ConnType type) {
  switch (type) {
    case ConnType::Local:
      return "local";
    case ConnType::Host:
      return "host";
    case ConnType::HostSsl:
      return "hostssl";
    case ConnType::HostNoSsl:
      return "hostnossl";
    case ConnType::HostGss:
      return "hostgssenc";
    case ConnType::HostNoGss:
      return "hostnogssenc";
  }
  return "host";
}

constexpr std::string_view kUnbuiltMethods[] = {
  "gss", "sspi", "pam", "bsd", "radius",
};

struct UnbuiltOption {
  std::string_view name;
  std::string_view methods;
};

constexpr UnbuiltOption kUnbuiltOptions[] = {
  {"krb_realm", "gssapi and sspi"},
  {"include_realm", "gssapi and sspi"},
  {"compat_realm", "sspi"},
  {"upn_username", "sspi"},
  {"pamservice", "pam"},
  {"pam_use_hostname", "pam"},
  {"radiusservers", "radius"},
  {"radiussecrets", "radius"},
  {"radiusports", "radius"},
  {"radiusidentifiers", "radius"},
};

struct LdapString {
  std::string_view name;
  std::string LdapOptions::* field;
};

constexpr LdapString kLdapStrings[] = {
  {"ldapprefix", &LdapOptions::prefix},
  {"ldapsuffix", &LdapOptions::suffix},
  {"ldapbasedn", &LdapOptions::basedn},
  {"ldapbinddn", &LdapOptions::binddn},
  {"ldapbindpasswd", &LdapOptions::bindpasswd},
  {"ldapsearchattribute", &LdapOptions::search_attribute},
  {"ldapsearchfilter", &LdapOptions::search_filter},
};

bool ParsePort(std::string_view text, uint16_t& port) {
  const auto* end = text.data() + text.size();
  const auto [last, ec] = fast_float::from_chars(text.data(), end, port);
  return ec == std::errc{} && last == end && port != 0;
}

bool ParseLdapUrl(std::string_view url, LdapOptions& ldap, std::string& error) {
  const auto fail = [&] {
    error = absl::StrCat("could not parse LDAP URL \"", url,
                         "\": Bad parameter to an ldap routine");
    return false;
  };
  const auto scheme_end = url.find("://");
  if (scheme_end == std::string_view::npos) {
    return fail();
  }
  auto scheme = absl::AsciiStrToLower(url.substr(0, scheme_end));
  if (scheme != "ldap" && scheme != "ldaps") {
    error = absl::StrCat("unsupported LDAP URL scheme: ", scheme);
    return false;
  }
  const std::string_view rest = url.substr(scheme_end + 3);
  const auto slash = rest.find('/');
  std::string_view host = rest.substr(0, slash);
  std::string_view port;
  if (host.starts_with('[')) {
    const auto close = host.find(']');
    if (close == std::string_view::npos) {
      return fail();
    }
    port = host.substr(close + 1);
    if (!port.empty() && !port.starts_with(':')) {
      return fail();
    }
    if (!port.empty()) {
      port.remove_prefix(1);
    }
    host = host.substr(1, close - 1);
  } else if (const auto colon = host.rfind(':');
             colon != std::string_view::npos) {
    port = host.substr(colon + 1);
    host = host.substr(0, colon);
  }
  if (!port.empty() && !ParsePort(port, ldap.port)) {
    return fail();
  }
  ldap.scheme = std::move(scheme);
  if (!host.empty()) {
    ldap.server = duckdb::StringUtil::URLDecode(host);
  }
  ldap.scope = LdapScope::Base;
  if (slash == std::string_view::npos) {
    return true;
  }
  const std::vector<std::string_view> parts =
    absl::StrSplit(rest.substr(slash + 1), absl::MaxSplits('?', 4));
  ldap.basedn = duckdb::StringUtil::URLDecode(parts[0]);
  if (parts.size() > 1 && !parts[1].empty()) {
    ldap.search_attribute =
      duckdb::StringUtil::URLDecode(parts[1].substr(0, parts[1].find(',')));
  }
  if (parts.size() > 2 && !parts[2].empty()) {
    if (absl::EqualsIgnoreCase(parts[2], "base")) {
      ldap.scope = LdapScope::Base;
    } else if (absl::EqualsIgnoreCase(parts[2], "one")) {
      ldap.scope = LdapScope::OneLevel;
    } else if (absl::EqualsIgnoreCase(parts[2], "sub")) {
      ldap.scope = LdapScope::Subtree;
    } else {
      return fail();
    }
  }
  if (parts.size() > 3 && !parts[3].empty()) {
    ldap.search_filter = duckdb::StringUtil::URLDecode(parts[3]);
  }
  return true;
}

bool ParseLdapOption(LdapOptions& ldap, std::string_view name,
                     std::string value, std::string& error) {
  if (name == "ldapurl") {
    return ParseLdapUrl(value, ldap, error);
  }
  if (name == "ldaptls") {
    ldap.tls = value == "1";
    return true;
  }
  if (name == "ldapscheme") {
    if (value != "ldap" && value != "ldaps") {
      error = absl::StrCat("invalid ldapscheme value: \"", value, "\"");
      return false;
    }
    ldap.scheme = std::move(value);
    return true;
  }
  if (name == "ldapserver") {
    ldap.server = std::move(value);
    return true;
  }
  if (name == "ldapport") {
    if (!ParsePort(value, ldap.port)) {
      error = absl::StrCat("invalid LDAP port number: \"", value, "\"");
      return false;
    }
    return true;
  }
  const auto* option = absl::c_find_if(
    kLdapStrings, [&](const LdapString& known) { return known.name == name; });
  SDB_ASSERT(option != std::end(kLdapStrings));
  ldap.*(option->field) = std::move(value);
  return true;
}

bool IsLdapOption(std::string_view name) {
  return name == "ldapurl" || name == "ldaptls" || name == "ldapscheme" ||
         name == "ldapserver" || name == "ldapport" ||
         absl::c_any_of(kLdapStrings, [&](const LdapString& known) {
           return known.name == name;
         });
}

bool ParseOption(Rule& rule, std::string_view name, std::string value,
                 std::string& error) {
  const auto only_for = [&](std::string_view methods) {
    error =
      absl::StrCat("authentication option \"", name,
                   "\" is only valid for authentication methods ", methods);
    return false;
  };
  const auto method = rule.method;
  if (name == "map") {
    if (method != Method::Ident && method != Method::Peer &&
        method != Method::Cert && method != Method::Oauth) {
      return only_for("ident, peer, gssapi, sspi, cert, and oauth");
    }
    rule.map = std::move(value);
    return true;
  }
  if (name == "clientcert" || name == "clientname") {
    if (rule.conntype != ConnType::HostSsl) {
      error =
        absl::StrCat(name, " can only be configured for \"hostssl\" rows");
      return false;
    }
    if (name == "clientname") {
      if (value != "CN" && value != "DN") {
        error = absl::StrCat("invalid value for clientname: \"", value, "\"");
        return false;
      }
      rule.clientname = value == "CN" ? ClientName::Cn : ClientName::Dn;
      return true;
    }
    if (value == "verify-full") {
      rule.clientcert = ClientCert::VerifyFull;
      return true;
    }
    if (value != "verify-ca") {
      error = absl::StrCat("invalid value for clientcert: \"", value, "\"");
      return false;
    }
    if (method == Method::Cert) {
      error =
        "clientcert only accepts \"verify-full\" when using \"cert\" "
        "authentication";
      return false;
    }
    rule.clientcert = ClientCert::VerifyCa;
    return true;
  }
  if (IsLdapOption(name)) {
    if (method != Method::Ldap) {
      return only_for("ldap");
    }
    return ParseLdapOption(rule.ldap, name, std::move(value), error);
  }
  if (name == "issuer" || name == "scope" || name == "validator" ||
      name == "delegate_ident_mapping") {
    if (method != Method::Oauth) {
      return only_for("oauth");
    }
    if (name == "issuer") {
      rule.oauth.issuer = std::move(value);
      return true;
    }
    if (name == "scope") {
      rule.oauth.scope = std::move(value);
      return true;
    }
    if (name == "delegate_ident_mapping" && value != "1") {
      return true;
    }
    error = absl::StrCat("authentication option \"", name,
                         "\" needs an OAuth validator library, which this "
                         "build does not load");
    return false;
  }
  if (const auto* option = absl::c_find_if(
        kUnbuiltOptions,
        [&](const UnbuiltOption& known) { return known.name == name; });
      option != std::end(kUnbuiltOptions)) {
    return only_for(option->methods);
  }
  error =
    absl::StrCat("unrecognized authentication option name: \"", name, "\"");
  return false;
}

bool CheckRequiredOptions(Rule& rule, std::string& error) {
  const auto require = [&](bool set, std::string_view option) {
    if (!set) {
      error = absl::StrCat("authentication method \"", MethodName(rule.method),
                           "\" requires argument \"", option, "\" to be set");
    }
    return set;
  };
  if (rule.method == Method::Ldap) {
    const auto& ldap = rule.ldap;
    if (!require(!ldap.server.empty(), "ldapserver")) {
      return false;
    }
    if (!ldap.prefix.empty() || !ldap.suffix.empty()) {
      if (!ldap.basedn.empty() || !ldap.binddn.empty() ||
          !ldap.bindpasswd.empty() || !ldap.search_attribute.empty() ||
          !ldap.search_filter.empty()) {
        error = "cannot mix options for simple bind and search+bind modes";
        return false;
      }
    } else if (ldap.basedn.empty()) {
      error =
        "authentication method \"ldap\" requires argument \"ldapbasedn\", "
        "\"ldapprefix\", or \"ldapsuffix\" to be set";
      return false;
    }
    if (!ldap.search_attribute.empty() && !ldap.search_filter.empty()) {
      error = "cannot use ldapsearchattribute together with ldapsearchfilter";
      return false;
    }
  }
  if (rule.method == Method::Cert) {
    rule.clientcert = ClientCert::VerifyFull;
  }
  if (rule.method == Method::Oauth) {
    return require(!rule.oauth.scope.empty(), "scope") &&
           require(!rule.oauth.issuer.empty(), "issuer");
  }
  return true;
}

bool ParseAddress(AuthFileLine& line, size_t& index, Rule& rule,
                  std::string& error) {
  const auto& token = line.fields[index][0];
  if (IsKeyword(token, "all")) {
    rule.address.kind = AddrMatcher::Kind::All;
    return true;
  }
  if (IsKeyword(token, "samehost")) {
    rule.address.kind = AddrMatcher::Kind::SameHost;
    return true;
  }
  if (IsKeyword(token, "samenet")) {
    rule.address.kind = AddrMatcher::Kind::SameNet;
    return true;
  }
  const std::string_view text = token.value;
  const auto slash = text.find('/');
  const auto host = text.substr(0, slash);
  int family = 0;
  std::array<uint8_t, 16> addr{};
  if (!PtonAny(host, family, addr)) {
    if (slash != std::string_view::npos) {
      error = absl::StrCat(
        "specifying both host name and CIDR mask is invalid: \"", text, "\"");
      return false;
    }
    rule.address.kind = AddrMatcher::Kind::Hostname;
    rule.address.hostname = host;
    return true;
  }
  if (slash != std::string_view::npos) {
    auto block = ParseAddressBlock(text);
    if (!block) {
      error = absl::StrCat("invalid CIDR mask in address \"", text, "\"");
      return false;
    }
    rule.address = *std::move(block);
    return true;
  }
  if (++index == line.fields.size()) {
    error = "end-of-line before netmask specification";
    return false;
  }
  if (line.fields[index].size() != 1) {
    error = "multiple values specified for netmask";
    return false;
  }
  const std::string_view mask = line.fields[index][0].value;
  int mask_family = 0;
  std::array<uint8_t, 16> mask_bytes{};
  if (!PtonAny(mask, mask_family, mask_bytes)) {
    error =
      absl::StrCat("invalid IP mask \"", mask, "\": Name or service not known");
    return false;
  }
  if (mask_family != family) {
    error = "IP address and mask do not match";
    return false;
  }
  rule.address = {.kind = AddrMatcher::Kind::Mask,
                  .family = family,
                  .addr = addr,
                  .mask = mask_bytes};
  return true;
}

bool TakeNames(AuthField& field, std::vector<AuthToken>& names,
               std::string& error) {
  names = std::move(field);
  for (auto& token : names) {
    if (!CompileAuthToken(token, error)) {
      return false;
    }
  }
  return true;
}

bool ParseMethod(std::string_view name, Method& method, std::string& error) {
  for (const auto candidate : magic_enum::enum_values<Method>()) {
    if (candidate != Method::ImplicitReject && MethodName(candidate) == name) {
      method = candidate;
      return true;
    }
  }
  if (absl::c_linear_search(kUnbuiltMethods, name)) {
    error = absl::StrCat("invalid authentication method \"", name,
                         "\": not supported by this build");
  } else {
    error = absl::StrCat("invalid authentication method \"", name, "\"");
  }
  return false;
}

bool ParseLine(AuthFileLine& line, Rule& rule, std::string& error) {
  rule.line_number = line.line_number;
  rule.file = line.file;
  auto& fields = line.fields;
  const auto single = [&](size_t index, std::string_view what) {
    if (fields[index].size() != 1) {
      error = absl::StrCat("multiple values specified for ", what);
      return false;
    }
    return true;
  };

  if (!single(0, "connection type")) {
    return false;
  }
  const std::string_view conntype = fields[0][0].value;
  constexpr auto kTypes = magic_enum::enum_values<ConnType>();
  const auto type = absl::c_find_if(kTypes, [&](ConnType candidate) {
    return ConnTypeName(candidate) == conntype;
  });
  if (type == kTypes.end()) {
    error = absl::StrCat("invalid connection type \"", conntype, "\"");
    return false;
  }
  rule.conntype = *type;
  const bool local = rule.conntype == ConnType::Local;

  if (fields.size() < 2) {
    error = "end-of-line before database specification";
    return false;
  }
  if (!TakeNames(fields[1], rule.databases, error)) {
    return false;
  }
  if (fields.size() < 3) {
    error = "end-of-line before role specification";
    return false;
  }
  if (!TakeNames(fields[2], rule.roles, error)) {
    return false;
  }

  size_t index = 3;
  if (!local) {
    if (fields.size() <= index) {
      error = "end-of-line before IP address specification";
      return false;
    }
    if (!single(index, "host address") ||
        !ParseAddress(line, index, rule, error)) {
      return false;
    }
    ++index;
  }

  if (fields.size() <= index) {
    error = "end-of-line before authentication method";
    return false;
  }
  if (!single(index, "authentication type") ||
      !ParseMethod(fields[index][0].value, rule.method, error)) {
    return false;
  }
  if (local && rule.method == Method::Ident) {
    rule.method = Method::Peer;
  }
  if (!local && rule.method == Method::Peer) {
    error = "peer authentication is only supported on local sockets";
    return false;
  }
  if (rule.conntype != ConnType::HostSsl && rule.method == Method::Cert) {
    error = "cert authentication is only supported on hostssl connections";
    return false;
  }

  for (++index; index < fields.size(); ++index) {
    for (auto& token : fields[index]) {
      const auto eq = token.value.find('=');
      if (eq == std::string::npos) {
        error = absl::StrCat("authentication option not in name=value format: ",
                             token.value);
        return false;
      }
      const std::string name = token.value.substr(0, eq);
      token.value.erase(0, eq + 1);
      if (!ParseOption(rule, name, std::move(token.value), error)) {
        return false;
      }
    }
  }
  return CheckRequiredOptions(rule, error);
}

void ToSockaddr(int family, const std::array<uint8_t, 16>& addr,
                sockaddr_storage& storage, socklen_t& length) {
  if (family == AF_INET) {
    auto& in = reinterpret_cast<sockaddr_in&>(storage);
    in.sin_family = AF_INET;
    std::memcpy(&in.sin_addr, addr.data(), sizeof(in.sin_addr));
    length = sizeof(in);
  } else {
    auto& in6 = reinterpret_cast<sockaddr_in6&>(storage);
    in6.sin6_family = AF_INET6;
    std::memcpy(&in6.sin6_addr, addr.data(), sizeof(in6.sin6_addr));
    length = sizeof(in6);
  }
}

void FromSockaddr(const sockaddr& address, std::array<uint8_t, 16>& out) {
  if (address.sa_family == AF_INET) {
    std::memcpy(out.data(),
                &reinterpret_cast<const sockaddr_in&>(address).sin_addr, 4);
  } else {
    std::memcpy(out.data(),
                &reinterpret_cast<const sockaddr_in6&>(address).sin6_addr, 16);
  }
}

std::string LookupHostname(const ClientInfo& client) {
  sockaddr_storage storage{};
  socklen_t length = 0;
  ToSockaddr(client.family, client.addr, storage, length);
  std::array<char, NI_MAXHOST> name{};
  if (getnameinfo(reinterpret_cast<const sockaddr*>(&storage), length,
                  name.data(), name.size(), nullptr, 0, NI_NAMEREQD) != 0) {
    return {};
  }
  addrinfo hints{};
  hints.ai_family = client.family;
  addrinfo* found = nullptr;
  if (getaddrinfo(name.data(), nullptr, &hints, &found) != 0) {
    return {};
  }
  absl::Cleanup release = [&] { freeaddrinfo(found); };
  for (const auto* entry = found; entry; entry = entry->ai_next) {
    std::array<uint8_t, 16> resolved{};
    FromSockaddr(*entry->ai_addr, resolved);
    if (entry->ai_family == client.family && resolved == client.addr) {
      return name.data();
    }
  }
  return {};
}

std::vector<AddrMatcher> LocalInterfaces() {
  std::vector<AddrMatcher> interfaces;
  ifaddrs* list = nullptr;
  if (getifaddrs(&list) != 0) {
    SDB_WARN(GENERAL,
             "error enumerating network interfaces: ", strerror(errno));
    return interfaces;
  }
  absl::Cleanup release = [&] { freeifaddrs(list); };
  for (const auto* entry = list; entry; entry = entry->ifa_next) {
    if (!entry->ifa_addr || (entry->ifa_addr->sa_family != AF_INET &&
                             entry->ifa_addr->sa_family != AF_INET6)) {
      continue;
    }
    auto& local = interfaces.emplace_back(AddrMatcher{
      .kind = AddrMatcher::Kind::Mask, .family = entry->ifa_addr->sa_family});
    FromSockaddr(*entry->ifa_addr, local.addr);
    if (entry->ifa_netmask) {
      FromSockaddr(*entry->ifa_netmask, local.mask);
    } else {
      MaskFromPrefix(FamilyWidth(local.family), local.mask);
    }
  }
  return interfaces;
}

bool AddressMatches(const AddrMatcher& address, const ClientInfo& client) {
  switch (address.kind) {
    case AddrMatcher::Kind::All:
      return true;
    case AddrMatcher::Kind::Mask:
      return address.Matches(client.family, client.addr);
    case AddrMatcher::Kind::Hostname: {
      if (!client.host) {
        return false;
      }
      auto& host = *client.host;
      if (!host.named) {
        host.name = LookupHostname(client);
        host.named = true;
      }
      return !host.name.empty() && HostnameMatches(address.hostname, host.name);
    }
    case AddrMatcher::Kind::SameHost:
    case AddrMatcher::Kind::SameNet: {
      if (!client.host) {
        return false;
      }
      auto& host = *client.host;
      if (!host.listed) {
        host.interfaces = LocalInterfaces();
        host.listed = true;
      }
      return absl::c_any_of(host.interfaces, [&](const AddrMatcher& local) {
        if (local.family != client.family) {
          return false;
        }
        return address.kind == AddrMatcher::Kind::SameHost
                 ? local.addr == client.addr
                 : local.Contains(client.addr);
      });
    }
  }
  return false;
}

bool DatabaseMatches(std::span<const AuthToken> databases,
                     const ClientInfo& client, MembershipFn is_member) {
  return absl::c_any_of(databases, [&](const AuthToken& token) {
    if (IsKeyword(token, "all")) {
      return true;
    }
    if (IsKeyword(token, "sameuser")) {
      return client.database == client.user;
    }
    if (IsKeyword(token, "samerole") || IsKeyword(token, "samegroup")) {
      return is_member(client.user, client.database);
    }
    if (IsKeyword(token, "replication")) {
      return false;
    }
    if (token.regex) {
      return re2::RE2::PartialMatch(client.database, *token.regex);
    }
    return token.value == client.database;
  });
}

std::array<uint8_t, 16> V4Mapped(const std::array<uint8_t, 16>& v4) {
  std::array<uint8_t, 16> mapped{};
  mapped[10] = 0xff;
  mapped[11] = 0xff;
  std::copy_n(v4.begin(), 4, mapped.begin() + 12);
  return mapped;
}

std::string SafetyRules() {
  const std::string_view super = irs::StaticStrings::kDefaultUser;
  return absl::StrCat("local all ", super, " trust\n", "host all ", super,
                      " 127.0.0.1/32 trust\n", "host all ", super,
                      " ::1/128 trust\n");
}

constexpr std::string_view kDefaultRules =
  "local all all scram-sha-256\n"
  "host all all 0.0.0.0/0 scram-sha-256\n"
  "host all all ::0/0 scram-sha-256\n";

Ruleset ParseTrusted(std::string_view text) {
  std::string error;
  auto ruleset = Parse(text, {}, error);
  SDB_ASSERT(error.empty());
  for (auto& rule : ruleset.rules) {
    rule.line_number = 0;
  }
  return ruleset;
}

Ruleset ParseLive(std::string_view text, std::string_view file,
                  std::string& error) {
  auto user = Parse(text, file, error);
  if (!error.empty()) {
    return {};
  }
  if (user.rules.empty()) {
    user = ParseTrusted(kDefaultRules);
  }
  auto live = ParseTrusted(SafetyRules());
  live.rules.reserve(live.rules.size() + user.rules.size());
  absl::c_move(user.rules, std::back_inserter(live.rules));
  live.files = std::move(user.files);
  live.resolves_host = user.resolves_host;
  return live;
}

AuthConfig<Ruleset>& HbaConfig() {
  static AuthConfig<Ruleset> gConfig{"hba", &ParseLive};
  return gConfig;
}

std::string RenderAddress(int family, const std::array<uint8_t, 16>& bytes) {
  std::array<char, INET6_ADDRSTRLEN> buffer{};
  if (!inet_ntop(family, bytes.data(), buffer.data(), buffer.size())) {
    return {};
  }
  return buffer.data();
}

std::vector<std::string> RenderOptions(const Rule& rule) {
  std::vector<std::string> options;
  if (!rule.map.empty()) {
    options.push_back(absl::StrCat("map=", rule.map));
  }
  if (rule.clientcert != ClientCert::Off) {
    options.emplace_back(rule.clientcert == ClientCert::VerifyCa
                           ? "clientcert=verify-ca"
                           : "clientcert=verify-full");
  }
  if (rule.method == Method::Ldap) {
    const auto& ldap = rule.ldap;
    options.push_back(absl::StrCat("ldapserver=", ldap.server));
    if (ldap.port != 0) {
      options.push_back(absl::StrCat("ldapport=", ldap.port));
    }
    if (!ldap.scheme.empty()) {
      options.push_back(absl::StrCat("ldapscheme=", ldap.scheme));
    }
    if (ldap.tls) {
      options.emplace_back("ldaptls=true");
    }
    for (const auto& [name, field] : kLdapStrings) {
      if (const auto& value = ldap.*field; !value.empty()) {
        options.push_back(absl::StrCat(name, "=", value));
      }
    }
    if (ldap.scope != LdapScope::Base) {
      options.push_back(
        absl::StrCat("ldapscope=", static_cast<uint32_t>(ldap.scope)));
    }
  }
  if (rule.method == Method::Oauth) {
    options.push_back(absl::StrCat("issuer=", rule.oauth.issuer));
    options.push_back(absl::StrCat("scope=", rule.oauth.scope));
  }
  return options;
}

}  // namespace

std::optional<AddrMatcher> ParseAddressBlock(std::string_view text) {
  const auto slash = text.find('/');
  AddrMatcher block{.kind = AddrMatcher::Kind::Mask};
  if (!PtonAny(text.substr(0, slash), block.family, block.addr)) {
    return std::nullopt;
  }
  auto prefix = FamilyWidth(block.family);
  if (slash != std::string_view::npos) {
    const std::string_view digits = text.substr(slash + 1);
    const auto* end = digits.data() + digits.size();
    const auto [last, ec] = fast_float::from_chars(digits.data(), end, prefix);
    if (ec != std::errc{} || last != end ||
        prefix > FamilyWidth(block.family)) {
      return std::nullopt;
    }
  }
  MaskFromPrefix(prefix, block.mask);
  return block;
}

std::string_view MethodName(Method method) {
  switch (method) {
    case Method::ImplicitReject:
    case Method::Reject:
      return "reject";
    case Method::Trust:
      return "trust";
    case Method::Password:
      return "password";
    case Method::Md5:
      return "md5";
    case Method::Scram:
      return "scram-sha-256";
    case Method::Ident:
      return "ident";
    case Method::Peer:
      return "peer";
    case Method::Ldap:
      return "ldap";
    case Method::Cert:
      return "cert";
    case Method::Oauth:
      return "oauth";
  }
  return "reject";
}

bool RoleMatches(const AuthToken& token, std::string_view role,
                 MembershipFn is_member) {
  if (IsMemberCheck(token)) {
    return is_member(role, std::string_view{token.value}.substr(1));
  }
  if (IsKeyword(token, "all")) {
    return true;
  }
  if (token.regex) {
    return re2::RE2::PartialMatch(role, *token.regex);
  }
  return token.value == role;
}

bool AddrMatcher::Contains(const std::array<uint8_t, 16>& candidate) const {
  for (size_t i = 0; i < candidate.size(); ++i) {
    if ((candidate[i] & mask[i]) != (addr[i] & mask[i])) {
      return false;
    }
  }
  return true;
}

bool AddrMatcher::Matches(int client_family,
                          const std::array<uint8_t, 16>& client_addr) const {
  if (kind == Kind::All) {
    return true;
  }
  if (kind != Kind::Mask) {
    return false;
  }
  if (client_family == family) {
    return Contains(client_addr);
  }
  return client_family == AF_INET && family == AF_INET6 &&
         Contains(V4Mapped(client_addr));
}

bool HostnameMatches(std::string_view pattern, std::string_view hostname) {
  if (pattern.starts_with('.')) {
    return hostname.size() >= pattern.size() &&
           absl::EqualsIgnoreCase(
             pattern, hostname.substr(hostname.size() - pattern.size()));
  }
  return absl::EqualsIgnoreCase(pattern, hostname);
}

Decision Decide(std::span<const Rule> rules, const ClientInfo& client,
                MembershipFn is_member) {
  for (const auto& rule : rules) {
    if (rule.conntype == ConnType::Local) {
      if (!client.is_local) {
        continue;
      }
    } else if (client.is_local || rule.conntype == ConnType::HostGss ||
               (client.is_ssl ? rule.conntype == ConnType::HostNoSsl
                              : rule.conntype == ConnType::HostSsl) ||
               !AddressMatches(rule.address, client)) {
      continue;
    }
    if (DatabaseMatches(rule.databases, client, is_member) &&
        absl::c_any_of(rule.roles, [&](const AuthToken& token) {
          return RoleMatches(token, client.user, is_member);
        })) {
      return {.method = rule.method, .rule = &rule};
    }
  }
  return {};
}

Ruleset Parse(std::string_view text, std::string_view file,
              std::string& error) {
  auto tokenized = TokenizeAuthFile(text, file, error);
  if (!error.empty()) {
    return {};
  }
  Ruleset ruleset;
  ruleset.rules.reserve(tokenized.lines.size());
  for (auto& line : tokenized.lines) {
    auto& rule = ruleset.rules.emplace_back();
    std::string message;
    if (!ParseLine(line, rule, message)) {
      error = AuthLineError(tokenized, line, message);
      return {};
    }
    ruleset.resolves_host |= rule.address.kind != AddrMatcher::Kind::All &&
                             rule.address.kind != AddrMatcher::Kind::Mask;
  }
  ruleset.files = std::move(tokenized.files);
  return ruleset;
}

std::shared_ptr<const Ruleset> GetHbaRuleset() { return HbaConfig().Get(); }

void SetHbaConfig(std::string path) { HbaConfig().SetPath(std::move(path)); }

std::string SetHbaFromTextString(std::string_view text) {
  return HbaConfig().Set(text);
}

std::string LoadHbaFile(std::string& text) { return HbaConfig().Load(text); }

std::vector<RenderedRule> RenderHbaRules(const Ruleset& ruleset) {
  std::vector<RenderedRule> rows;
  rows.reserve(ruleset.rules.size());
  const auto values = [](std::span<const AuthToken> tokens) {
    std::vector<std::string_view> out;
    out.reserve(tokens.size());
    for (const auto& token : tokens) {
      out.emplace_back(token.value);
    }
    return out;
  };
  for (uint32_t number = 0; const auto& rule : ruleset.rules) {
    auto& row = rows.emplace_back();
    row.rule_number = ++number;
    row.line_number = rule.line_number;
    if (rule.line_number != 0) {
      row.file_name = ruleset.files[rule.file];
    }
    row.type = ConnTypeName(rule.conntype);
    row.databases = values(rule.databases);
    row.roles = values(rule.roles);
    row.auth_method = MethodName(rule.method);
    row.options = RenderOptions(rule);
    if (rule.conntype == ConnType::Local) {
      continue;
    }
    switch (rule.address.kind) {
      case AddrMatcher::Kind::All:
        row.address = "all";
        break;
      case AddrMatcher::Kind::SameHost:
        row.address = "samehost";
        break;
      case AddrMatcher::Kind::SameNet:
        row.address = "samenet";
        break;
      case AddrMatcher::Kind::Hostname:
        row.address = rule.address.hostname;
        break;
      case AddrMatcher::Kind::Mask:
        row.address = RenderAddress(rule.address.family, rule.address.addr);
        row.netmask = RenderAddress(rule.address.family, rule.address.mask);
        break;
    }
  }
  return rows;
}

}  // namespace sdb::network::pg::hba
