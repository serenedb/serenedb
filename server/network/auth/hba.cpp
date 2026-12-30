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

#include "server/network/auth/hba.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <ada.h>
#include <arpa/inet.h>
#include <fast_float/fast_float.h>
#include <ifaddrs.h>
#include <netdb.h>
#include <re2/re2.h>

#include <atomic>
#include <cstring>
#include <iterator>
#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <utility>

#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/string/parse_number.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/catalog/static_strings.hpp"

namespace sdb::network::pg::hba {
namespace {

namespace ip = asio_ns::ip;

constexpr std::string_view kConnTypes[] = {
  "local", "host", "hostssl", "hostnossl", "hostgssenc", "hostnogssenc",
};
static_assert(std::size(kConnTypes) == magic_enum::enum_count<ConnType>());

constexpr std::string_view kMethods[] = {
  "reject", "trust", "reject", "password", "md5", "scram-sha-256",
  "ident",  "peer",  "gss",    "sspi",     "pam", "bsd",
  "ldap",   "cert",  "radius", "oauth",    "jwt",
};
static_assert(std::size(kMethods) == magic_enum::enum_count<Method>());

constexpr std::string_view kLdapScopes[] = {"base", "one", "sub"};
static_assert(std::size(kLdapScopes) == magic_enum::enum_count<LdapScope>());

struct AddressKeyword {
  std::string_view name;
  AddrMatcher::Kind kind;
};

constexpr AddressKeyword kAddressKeywords[] = {
  {"all", AddrMatcher::Kind::All},
  {"samehost", AddrMatcher::Kind::SameHost},
  {"samenet", AddrMatcher::Kind::SameNet},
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

struct RadiusList {
  std::string_view name;
  std::string_view what;
  std::vector<std::string> RadiusOptions::* field;
};

constexpr RadiusList kRadiusLists[] = {
  {"radiusservers", "server", &RadiusOptions::servers},
  {"radiussecrets", "secret", &RadiusOptions::secrets},
  {"radiusidentifiers", "identifiers", &RadiusOptions::identifiers},
};

constinit const re2::LazyRE2 kListItem = {
  R"re(\s*("(?:[^"]|"")*"|[^\s,"][^\s,]*)\s*(,?))re",
  re2::RE2::Latin1,
};

constexpr std::string_view kDefaultRules =
  "local all all scram-sha-256\n"
  "host all all 0.0.0.0/0 scram-sha-256\n"
  "host all all ::0/0 scram-sha-256\n";

template<typename Entry, size_t N>
const Entry* Find(const Entry (&table)[N], std::string_view name) {
  return irs::FindBy(table, &Entry::name, name);
}

ip::address PrefixMask(bool v4, uint32_t prefix) {
  ip::address_v6::bytes_type bytes{};
  for (uint32_t bit = 0; bit < prefix; ++bit) {
    bytes[bit / 8] |= static_cast<uint8_t>(0x80u >> (bit % 8));
  }
  if (v4) {
    return ip::address_v4{{bytes[0], bytes[1], bytes[2], bytes[3]}};
  }
  return ip::address_v6{bytes};
}

ip::address_v6::bytes_type Bytes(const ip::address& address) {
  return address.is_v6()
           ? address.to_v6().to_bytes()
           : ip::make_address_v6(ip::v4_mapped, address.to_v4()).to_bytes();
}

ip::address FromSockaddr(const sockaddr& address, int family) {
  if (family == AF_INET) {
    return ip::address_v4{
      ntohl(reinterpret_cast<const sockaddr_in&>(address).sin_addr.s_addr)};
  }
  ip::address_v6::bytes_type bytes;
  std::memcpy(bytes.data(),
              &reinterpret_cast<const sockaddr_in6&>(address).sin6_addr,
              bytes.size());
  return ip::address_v6{bytes};
}

bool ParseLdapUrl(std::string_view url, LdapOptions& ldap, std::string& error) {
  const auto fail = [&] {
    error = absl::StrCat("could not parse LDAP URL \"", url,
                         "\": Bad parameter to an ldap routine");
    return false;
  };
  const auto parsed = ada::parse<ada::url_aggregator>(url);
  if (!parsed || !parsed->has_hostname()) {
    return fail();
  }
  std::string_view scheme = parsed->get_protocol();
  scheme.remove_suffix(1);
  if (scheme != "ldap" && scheme != "ldaps") {
    error = absl::StrCat("unsupported LDAP URL scheme: ", scheme);
    return false;
  }
  if (parsed->has_port()) {
    const auto port = irs::ParsePort(parsed->get_port());
    if (!port) {
      return fail();
    }
    ldap.port = *port;
  }
  ldap.scheme = scheme;
  if (std::string_view host = parsed->get_hostname(); !host.empty()) {
    if (host.starts_with('[')) {
      host = host.substr(1, host.size() - 2);
    }
    ldap.server = duckdb::StringUtil::URLDecode(host);
  }
  ldap.scope = LdapScope::Base;
  if (const auto path = parsed->get_pathname(); !path.empty()) {
    ldap.basedn = duckdb::StringUtil::URLDecode(absl::StripPrefix(path, "/"));
  }
  const std::vector<std::string_view> parts = absl::StrSplit(
    absl::StripPrefix(parsed->get_search(), "?"), absl::MaxSplits('?', 3));
  if (!parts[0].empty()) {
    ldap.search_attribute =
      duckdb::StringUtil::URLDecode(parts[0].substr(0, parts[0].find(',')));
  }
  if (parts.size() > 1 && !parts[1].empty()) {
    const auto* scope =
      absl::c_find_if(kLdapScopes, [&](std::string_view name) {
        return absl::EqualsIgnoreCase(name, parts[1]);
      });
    if (scope == std::end(kLdapScopes)) {
      return fail();
    }
    ldap.scope = static_cast<LdapScope>(scope - std::begin(kLdapScopes));
  }
  if (parts.size() > 2 && !parts[2].empty()) {
    ldap.search_filter = duckdb::StringUtil::URLDecode(parts[2]);
  }
  return true;
}

bool IsLdapOption(std::string_view name) {
  return name == "ldapurl" || name == "ldaptls" || name == "ldapscheme" ||
         name == "ldapserver" || name == "ldapport" || Find(kLdapStrings, name);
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
    const auto port = irs::ParsePort(value);
    if (!port) {
      error = absl::StrCat("invalid LDAP port number: \"", value, "\"");
      return false;
    }
    ldap.port = *port;
    return true;
  }
  ldap.*(Find(kLdapStrings, name)->field) = std::move(value);
  return true;
}

bool SplitList(std::string_view text, std::vector<std::string>& items) {
  if (text.find_first_not_of(" \t\n\r\f") == std::string_view::npos) {
    return true;
  }
  std::string_view item;
  std::string_view comma;
  do {
    if (!re2::RE2::Consume(&text, *kListItem, &item, &comma)) {
      return false;
    }
    if (item.starts_with('"')) {
      items.push_back(absl::StrReplaceAll(item.substr(1, item.size() - 2),
                                          {{R"("")", R"(")"}}));
    } else {
      items.emplace_back(item);
    }
  } while (!comma.empty());
  return text.empty();
}

bool ParseRadiusOption(RadiusOptions& radius, std::string_view name,
                       std::string_view value, std::string& error) {
  const auto* list = Find(kRadiusLists, name);
  std::vector<std::string> items;
  if (!SplitList(value, items)) {
    error = absl::StrCat("could not parse RADIUS ", list ? list->what : "port",
                         " list \"", value, "\"");
    return false;
  }
  if (list) {
    radius.*(list->field) = std::move(items);
    return true;
  }
  radius.ports.resize(items.size());
  for (size_t i = 0; i < items.size(); ++i) {
    const auto port = irs::ParsePort(items[i]);
    if (!port) {
      error = absl::StrCat("invalid RADIUS port number: \"", value, "\"");
      return false;
    }
    radius.ports[i] = *port;
  }
  return true;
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
        method != Method::Cert && method != Method::Oauth &&
        method != Method::Jwt) {
      return only_for("ident, peer, gssapi, sspi, cert, oauth, and jwt");
    }
    rule.map = std::move(value);
    return true;
  }
  if (name == "password_method") {
    if (method != Method::Oauth && method != Method::Jwt) {
      return only_for("oauth and jwt");
    }
    if (value != MethodName(Method::Scram)) {
      error =
        absl::StrCat("invalid value for password_method: \"", value, "\"");
      return false;
    }
    rule.password_method = Method::Scram;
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
  if (name == "radiusports" || Find(kRadiusLists, name)) {
    if (method != Method::Radius) {
      return only_for("radius");
    }
    return ParseRadiusOption(rule.radius, name, value, error);
  }
  if (name == "issuer" || name == "scope" || name == "audience" ||
      name == "validator" || name == "delegate_ident_mapping") {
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
    if (name == "audience") {
      rule.oauth.audience = std::move(value);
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
  if (name.starts_with("jwt_")) {
    if (method != Method::Jwt) {
      return only_for("jwt");
    }
    auto& jwt = rule.jwt;
    if (name == "jwt_jwks_path") {
      jwt.jwks_path = std::move(value);
      return true;
    }
    if (name == "jwt_jwks_url") {
      jwt.jwks_url = std::move(value);
      return true;
    }
    if (name == "jwt_matching_claim_key") {
      jwt.matching_claim_key = std::move(value);
      return true;
    }
    if (name == "jwt_issuers" || name == "jwt_audiences") {
      auto& list = name == "jwt_issuers" ? jwt.issuers : jwt.audiences;
      list.clear();
      if (!SplitList(value, list)) {
        error =
          absl::StrCat("could not parse \"", name, "\" list \"", value, "\"");
        return false;
      }
      return true;
    }
  }
  if (const auto* option = Find(kUnbuiltOptions, name)) {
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
  if (rule.method == Method::Cert) {
    rule.clientcert = ClientCert::VerifyFull;
  }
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
  if (rule.method == Method::Radius) {
    const auto& radius = rule.radius;
    const auto per_server = [&](size_t count, std::string_view what) {
      if (count <= 1 || count == radius.servers.size()) {
        return true;
      }
      error = absl::StrCat("the number of RADIUS ", what, " (", count,
                           ") must be 1 or the same as the number of RADIUS "
                           "servers (",
                           radius.servers.size(), ")");
      return false;
    };
    return require(!radius.servers.empty(), "radiusservers") &&
           require(!radius.secrets.empty(), "radiussecrets") &&
           per_server(radius.secrets.size(), "secrets") &&
           per_server(radius.ports.size(), "ports") &&
           per_server(radius.identifiers.size(), "identifiers");
  }
  if (rule.method == Method::Oauth) {
    return require(!rule.oauth.scope.empty(), "scope") &&
           require(!rule.oauth.issuer.empty(), "issuer");
  }
  if (rule.method == Method::Jwt) {
    const auto& jwt = rule.jwt;
    if (jwt.jwks_path.empty() && jwt.jwks_url.empty()) {
      error =
        "authentication method \"jwt\" requires argument \"jwt_jwks_url\" or "
        "\"jwt_jwks_path\" to be set";
      return false;
    }
    return require(!jwt.issuers.empty(), "jwt_issuers") &&
           require(!jwt.audiences.empty(), "jwt_audiences") &&
           require(!jwt.matching_claim_key.empty(), "jwt_matching_claim_key");
  }
  return true;
}

bool ParseAddress(std::span<const AuthField> fields, size_t& index,
                  AddrMatcher& address, std::string& error) {
  const auto& token = fields[index][0];
  for (const auto& [name, kind] : kAddressKeywords) {
    if (IsKeyword(token, name)) {
      address.kind = kind;
      return true;
    }
  }
  const std::string_view text = token.value;
  const auto slash = text.find('/');
  asio_ns::error_code ec;
  const auto host = ip::make_address(text.substr(0, slash), ec);
  if (ec) {
    if (slash != std::string_view::npos) {
      error = absl::StrCat(
        "specifying both host name and CIDR mask is invalid: \"", text, "\"");
      return false;
    }
    address = {.kind = AddrMatcher::Kind::Hostname, .hostname = token.value};
    return true;
  }
  if (slash != std::string_view::npos) {
    auto subnet = ParseSubnet(text);
    if (!subnet) {
      error = absl::StrCat("invalid CIDR mask in address \"", text, "\"");
      return false;
    }
    address = {.kind = AddrMatcher::Kind::Mask, .subnet = *std::move(subnet)};
    return true;
  }
  if (++index == fields.size()) {
    error = "end-of-line before netmask specification";
    return false;
  }
  if (fields[index].size() != 1) {
    error = "multiple values specified for netmask";
    return false;
  }
  const std::string_view text_mask = fields[index][0].value;
  const auto mask = ip::make_address(text_mask, ec);
  if (ec) {
    error = absl::StrCat("invalid IP mask \"", text_mask,
                         "\": Name or service not known");
    return false;
  }
  if (mask.is_v4() != host.is_v4()) {
    error = "IP address and mask do not match";
    return false;
  }
  address = {.kind = AddrMatcher::Kind::Mask, .subnet = {host, mask}};
  return true;
}

bool ParseMethod(std::string_view name, Method& method, std::string& error) {
  const auto names = std::span{kMethods}.subspan(1);
  const auto found = absl::c_find(names, name);
  if (found == names.end()) {
    error = absl::StrCat("invalid authentication method \"", name, "\"");
    return false;
  }
  method = static_cast<Method>(found - names.begin() + 1);
  if (method == Method::Gss || method == Method::Sspi ||
      method == Method::Pam || method == Method::Bsd) {
    error = absl::StrCat("invalid authentication method \"", name,
                         "\": not supported by this build");
    return false;
  }
  return true;
}

bool ParseLine(AuthFileLine& line, Rule& rule, std::string& error) {
  rule.line_number = line.line_number;
  rule.file = line.file;
  auto& fields = line.fields;
  size_t index = 0;
  const auto next = [&](std::string_view what) {
    if (++index == fields.size()) {
      error = absl::StrCat("end-of-line before ", what);
      return false;
    }
    return true;
  };
  const auto single = [&](std::string_view what) {
    if (fields[index].size() != 1) {
      error = absl::StrCat("multiple values specified for ", what);
      return false;
    }
    return true;
  };
  const auto names = [&](std::vector<AuthToken>& out) {
    out = std::move(fields[index]);
    for (auto& token : out) {
      if (!CompileAuthToken(token, error)) {
        return false;
      }
    }
    return true;
  };

  if (!single("connection type")) {
    return false;
  }
  const auto type = absl::c_find(kConnTypes, fields[0][0].value);
  if (type == std::end(kConnTypes)) {
    error =
      absl::StrCat("invalid connection type \"", fields[0][0].value, "\"");
    return false;
  }
  rule.conntype = static_cast<ConnType>(type - std::begin(kConnTypes));
  const bool local = rule.conntype == ConnType::Local;
  if (!next("database specification") || !names(rule.databases) ||
      !next("role specification") || !names(rule.roles)) {
    return false;
  }
  if (!local && (!next("IP address specification") || !single("host address") ||
                 !ParseAddress(fields, index, rule.address, error))) {
    return false;
  }
  if (!next("authentication method") || !single("authentication type") ||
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

std::string LookupHostname(const ip::address& client) {
  const ip::tcp::endpoint endpoint{client, 0};
  std::array<char, NI_MAXHOST> name;
  if (getnameinfo(endpoint.data(), endpoint.size(), name.data(), name.size(),
                  nullptr, 0, NI_NAMEREQD) != 0) {
    return {};
  }
  const addrinfo hints{.ai_family = endpoint.data()->sa_family};
  addrinfo* found = nullptr;
  if (getaddrinfo(name.data(), nullptr, &hints, &found) != 0) {
    return {};
  }
  absl::Cleanup release = [&] { freeaddrinfo(found); };
  const auto bytes = Bytes(client);
  for (const auto* entry = found; entry; entry = entry->ai_next) {
    if (Bytes(FromSockaddr(*entry->ai_addr, entry->ai_family)) == bytes) {
      return name.data();
    }
  }
  return {};
}

std::vector<Subnet> LocalInterfaces() {
  std::vector<Subnet> interfaces;
  ifaddrs* list = nullptr;
  if (getifaddrs(&list) != 0) {
    SDB_WARN(GENERAL,
             "error enumerating network interfaces: ", strerror(errno));
    return interfaces;
  }
  absl::Cleanup release = [&] { freeifaddrs(list); };
  for (const auto* entry = list; entry; entry = entry->ifa_next) {
    const int family = entry->ifa_addr ? entry->ifa_addr->sa_family : AF_UNSPEC;
    if (family != AF_INET && family != AF_INET6) {
      continue;
    }
    interfaces.push_back(
      {FromSockaddr(*entry->ifa_addr, family),
       entry->ifa_netmask
         ? FromSockaddr(*entry->ifa_netmask, family)
         : PrefixMask(family == AF_INET, family == AF_INET ? 32 : 128)});
  }
  return interfaces;
}

bool HostnameMatches(std::string_view pattern, std::string_view hostname) {
  return pattern.starts_with('.') ? absl::EndsWithIgnoreCase(hostname, pattern)
                                  : absl::EqualsIgnoreCase(pattern, hostname);
}

const std::string& HostName(HostLookup& host, const ip::address& client) {
  if (!host.named) {
    host.name = LookupHostname(client);
    host.named = true;
  }
  return host.name;
}

const std::vector<Subnet>& Interfaces(HostLookup& host) {
  if (host.interfaces.empty()) {
    host.interfaces = LocalInterfaces();
  }
  return host.interfaces;
}

bool AddressMatches(const AddrMatcher& matcher, const ip::address& client,
                    HostLookup& host) {
  switch (matcher.kind) {
    case AddrMatcher::Kind::All:
      return true;
    case AddrMatcher::Kind::Mask:
      return Contains(matcher.subnet, client);
    case AddrMatcher::Kind::Hostname: {
      const auto& name = HostName(host, client);
      return !name.empty() && HostnameMatches(matcher.hostname, name);
    }
    case AddrMatcher::Kind::SameHost:
    case AddrMatcher::Kind::SameNet:
      return absl::c_any_of(Interfaces(host), [&](const Subnet& local) {
        return matcher.kind == AddrMatcher::Kind::SameNet
                 ? Contains(local, client)
                 : Bytes(local.address) == Bytes(client);
      });
  }
  return false;
}

bool ConnectionMatches(const Rule& rule, const ClientInfo& client,
                       HostLookup& host) {
  if (rule.conntype == ConnType::Local) {
    return client.is_local;
  }
  return !client.is_local && rule.conntype != ConnType::HostGss &&
         rule.conntype !=
           (client.is_ssl ? ConnType::HostNoSsl : ConnType::HostSsl) &&
         AddressMatches(rule.address, client.address, host);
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
    user.rules = ParseTrusted(kDefaultRules).rules;
  }
  const std::string_view super = irs::StaticStrings::kDefaultUser;
  auto rules =
    ParseTrusted(absl::StrCat("local all ", super, " trust\n", "host all ",
                              super, " 127.0.0.1/32 trust\n", "host all ",
                              super, " ::1/128 trust\n"))
      .rules;
  rules.append_range(std::views::as_rvalue(user.rules));
  user.rules = std::move(rules);
  return user;
}

struct HbaState {
  AuthConfig<Ruleset> config{"hba", &ParseLive};
  std::atomic<bool> token_rules{false};
};

HbaState& Hba() {
  static HbaState gState;
  return gState;
}

AuthConfig<Ruleset>& HbaConfig() { return Hba().config; }

std::string Published(std::string error) {
  if (error.empty()) {
    Hba().token_rules.store(HbaConfig().Get()->token_rules,
                            std::memory_order_relaxed);
  }
  return error;
}

std::vector<std::string> RenderOptions(const Rule& rule) {
  std::vector<std::string> options;
  if (!rule.map.empty()) {
    options.push_back(absl::StrCat("map=", rule.map));
  }
  if (rule.password_method != Method::ImplicitReject) {
    options.push_back(
      absl::StrCat("password_method=", MethodName(rule.password_method)));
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
        absl::StrCat("ldapscope=", std::to_underlying(ldap.scope)));
    }
  }
  if (rule.method == Method::Radius) {
    for (const auto& [name, what, field] : kRadiusLists) {
      if (const auto& values = rule.radius.*field; !values.empty()) {
        options.push_back(absl::StrCat(name, "=", absl::StrJoin(values, ",")));
      }
    }
    if (!rule.radius.ports.empty()) {
      options.push_back(
        absl::StrCat("radiusports=", absl::StrJoin(rule.radius.ports, ",")));
    }
  }
  if (rule.method == Method::Oauth) {
    options.push_back(absl::StrCat("issuer=", rule.oauth.issuer));
    options.push_back(absl::StrCat("scope=", rule.oauth.scope));
    if (!rule.oauth.audience.empty()) {
      options.push_back(absl::StrCat("audience=", rule.oauth.audience));
    }
  }
  if (rule.method == Method::Jwt) {
    const auto& jwt = rule.jwt;
    if (!jwt.jwks_path.empty()) {
      options.push_back(absl::StrCat("jwt_jwks_path=", jwt.jwks_path));
    }
    if (!jwt.jwks_url.empty()) {
      options.push_back(absl::StrCat("jwt_jwks_url=", jwt.jwks_url));
    }
    options.push_back(
      absl::StrCat("jwt_issuers=", absl::StrJoin(jwt.issuers, ",")));
    options.push_back(
      absl::StrCat("jwt_audiences=", absl::StrJoin(jwt.audiences, ",")));
    options.push_back(
      absl::StrCat("jwt_matching_claim_key=", jwt.matching_claim_key));
  }
  return options;
}

std::vector<std::string_view> Values(std::span<const AuthToken> tokens) {
  return tokens | std::views::transform([](const AuthToken& token) {
           return std::string_view{token.value};
         }) |
         std::ranges::to<std::vector>();
}

}  // namespace

ip::address Canonical(const ip::address& address) {
  if (address.is_v4()) {
    return address;
  }
  auto v6 = address.to_v6();
  if (v6.is_v4_mapped()) {
    return ip::make_address_v4(ip::v4_mapped, v6);
  }
  v6.scope_id(0);
  return v6;
}

std::optional<Subnet> ParseSubnet(std::string_view text) {
  const auto slash = text.find('/');
  asio_ns::error_code ec;
  const auto address = ip::make_address(text.substr(0, slash), ec);
  if (ec) {
    return std::nullopt;
  }
  const uint32_t width = address.is_v4() ? 32 : 128;
  const auto prefix = slash == std::string_view::npos
                        ? width
                        : irs::ParseNumber<uint32_t>(text.substr(slash + 1));
  if (!prefix || *prefix > width) {
    return std::nullopt;
  }
  return Subnet{address, PrefixMask(address.is_v4(), *prefix)};
}

bool Contains(const Subnet& subnet, const ip::address& address) {
  const auto network = Bytes(subnet.address);
  const auto candidate = Bytes(address);
  auto mask = Bytes(subnet.mask);
  if (subnet.mask.is_v4()) {
    absl::c_fill_n(mask, 12, 0xff);
  }
  for (size_t i = 0; i < mask.size(); ++i) {
    if ((candidate[i] ^ network[i]) & mask[i]) {
      return false;
    }
  }
  return true;
}

bool Contains(std::span<const Subnet> subnets, const ip::address& address) {
  return absl::c_any_of(
    subnets, [&](const Subnet& subnet) { return Contains(subnet, address); });
}

std::string_view MethodName(Method method) {
  return kMethods[std::to_underlying(method)];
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

Decision Decide(std::span<const Rule> rules, const ClientInfo& client,
                HostLookup& host, MembershipFn is_member) {
  for (const auto& rule : rules) {
    if (ConnectionMatches(rule, client, host) &&
        DatabaseMatches(rule.databases, client, is_member) &&
        absl::c_any_of(rule.roles, [&](const AuthToken& token) {
          return RoleMatches(token, client.user, is_member);
        })) {
      return {.method = rule.method, .rule = &rule};
    }
  }
  return {};
}

const Rule* FirstRule(std::span<const Rule> rules, const ClientInfo& client,
                      HostLookup& host, MembershipFn is_member,
                      absl::FunctionRef<bool(const Rule& rule)> wanted) {
  return irs::FindIf(rules, [&](const auto& rule) {
    return wanted(rule) && ConnectionMatches(rule, client, host) &&
           DatabaseMatches(rule.databases, client, is_member);
  });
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
    if (!rule.jwt.jwks_path.empty()) {
      rule.jwt.jwks_path =
        LocateAuthPath(tokenized.files[line.file], rule.jwt.jwks_path);
    }
    ruleset.resolves_host |= rule.address.kind != AddrMatcher::Kind::All &&
                             rule.address.kind != AddrMatcher::Kind::Mask;
    ruleset.token_rules |=
      rule.method == Method::Oauth || rule.method == Method::Jwt;
  }
  ruleset.files = std::move(tokenized.files);
  return ruleset;
}

std::shared_ptr<const Ruleset> GetHbaRuleset() { return HbaConfig().Get(); }

void SetHbaConfig(std::string path) { HbaConfig().SetPath(std::move(path)); }

bool HasTokenRules() noexcept {
  return Hba().token_rules.load(std::memory_order_relaxed);
}

std::string SetHbaFromTextString(std::string_view text) {
  return Published(HbaConfig().Set(text));
}

std::string LoadHbaFile(std::string& text) {
  return Published(HbaConfig().Load(text));
}

std::vector<RenderedRule> RenderHbaRules(const Ruleset& ruleset) {
  std::vector<RenderedRule> rows;
  rows.reserve(ruleset.rules.size());
  for (uint32_t number = 0; const auto& rule : ruleset.rules) {
    auto& row = rows.emplace_back(RenderedRule{
      .rule_number = ++number,
      .line_number = rule.line_number,
      .file_name =
        rule.line_number == 0 ? std::string_view{} : ruleset.files[rule.file],
      .type = kConnTypes[std::to_underlying(rule.conntype)],
      .databases = Values(rule.databases),
      .roles = Values(rule.roles),
      .auth_method = MethodName(rule.method),
      .options = RenderOptions(rule),
    });
    const auto& address = rule.address;
    if (rule.conntype == ConnType::Local) {
      continue;
    }
    if (address.kind == AddrMatcher::Kind::Mask) {
      row.address = address.subnet.address.to_string();
      row.netmask = address.subnet.mask.to_string();
    } else if (address.kind == AddrMatcher::Kind::Hostname) {
      row.address = address.hostname;
    } else {
      row.address = absl::c_find_if(kAddressKeywords, [&](const auto& keyword) {
                      return keyword.kind == address.kind;
                    })->name;
    }
  }
  return rows;
}

}  // namespace sdb::network::pg::hba
