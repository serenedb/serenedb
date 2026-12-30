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

#pragma once

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "server/network/auth/config_file.hpp"
#include "server/network/io/asio_ns.hpp"

namespace sdb::network::pg::hba {

enum class ConnType : uint8_t {
  Local,
  Host,
  HostSsl,
  HostNoSsl,
  HostGss,
  HostNoGss,
};

enum class Method : uint8_t {
  ImplicitReject,
  Trust,
  Reject,
  Password,
  Md5,
  Scram,
  Ident,
  Peer,
  Gss,
  Sspi,
  Pam,
  Bsd,
  Ldap,
  Cert,
  Radius,
  Oauth,
  Jwt,
};

std::string_view MethodName(Method method);

using MembershipFn =
  absl::FunctionRef<bool(std::string_view user, std::string_view group)>;

bool RoleMatches(const AuthToken& token, std::string_view role,
                 MembershipFn is_member);

asio_ns::ip::address Canonical(const asio_ns::ip::address& address);

struct Subnet {
  asio_ns::ip::address address;
  asio_ns::ip::address mask;
};

std::optional<Subnet> ParseSubnet(std::string_view text);

bool Contains(const Subnet& subnet, const asio_ns::ip::address& address);

bool Contains(std::span<const Subnet> subnets,
              const asio_ns::ip::address& address);

struct AddrMatcher {
  enum class Kind : uint8_t {
    All,
    Mask,
    SameHost,
    SameNet,
    Hostname,
  };
  Kind kind = Kind::All;
  Subnet subnet;
  std::string hostname;
};

struct HostLookup {
  bool named = false;
  std::string name;
  std::vector<Subnet> interfaces;
};

struct ClientInfo {
  asio_ns::ip::address address;
  bool is_local = false;
  bool is_ssl = false;
  std::string_view user;
  std::string_view database;
};

enum class ClientCert : uint8_t {
  Off,
  VerifyCa,
  VerifyFull,
};

enum class ClientName : uint8_t {
  Cn,
  Dn,
};

enum class LdapScope : uint8_t {
  Base,
  OneLevel,
  Subtree,
};

struct LdapOptions {
  std::string scheme;
  std::string server;
  uint16_t port = 0;
  bool tls = false;
  LdapScope scope = LdapScope::Subtree;
  std::string prefix;
  std::string suffix;
  std::string basedn;
  std::string binddn;
  std::string bindpasswd;
  std::string search_attribute;
  std::string search_filter;
};

struct OauthOptions {
  std::string issuer;
  std::string scope;
  std::string audience;
};

struct JwtOptions {
  std::string jwks_path;
  std::string jwks_url;
  std::vector<std::string> issuers;
  std::vector<std::string> audiences;
  std::string matching_claim_key = "sub";
};

struct RadiusOptions {
  std::vector<std::string> servers;
  std::vector<std::string> secrets;
  std::vector<uint16_t> ports;
  std::vector<std::string> identifiers;
};

struct Rule {
  uint32_t line_number = 0;
  uint32_t file = 0;
  ConnType conntype = ConnType::Host;
  Method method = Method::ImplicitReject;
  Method password_method = Method::ImplicitReject;
  ClientCert clientcert = ClientCert::Off;
  ClientName clientname = ClientName::Cn;
  AddrMatcher address;
  std::vector<AuthToken> databases;
  std::vector<AuthToken> roles;
  std::string map;
  LdapOptions ldap;
  OauthOptions oauth;
  JwtOptions jwt;
  RadiusOptions radius;
};

struct Ruleset {
  std::vector<Rule> rules;
  std::vector<std::string> files;
  bool resolves_host = false;
  bool token_rules = false;
};

struct Decision {
  Method method = Method::ImplicitReject;
  const Rule* rule = nullptr;
};

Decision Decide(std::span<const Rule> rules, const ClientInfo& client,
                HostLookup& host, MembershipFn is_member);

const Rule* FirstRule(std::span<const Rule> rules, const ClientInfo& client,
                      HostLookup& host, MembershipFn is_member,
                      absl::FunctionRef<bool(const Rule& rule)> wanted);

Ruleset Parse(std::string_view text, std::string_view file, std::string& error);

std::shared_ptr<const Ruleset> GetHbaRuleset();

bool HasTokenRules() noexcept;

std::string SetHbaFromTextString(std::string_view text);

std::string LoadHbaFile(std::string& text);

void SetHbaConfig(std::string path);

struct RenderedRule {
  uint32_t rule_number = 0;
  uint32_t line_number = 0;
  std::string_view file_name;
  std::string_view type;
  std::vector<std::string_view> databases;
  std::vector<std::string_view> roles;
  std::string address;
  std::string netmask;
  std::string_view auth_method;
  std::vector<std::string> options;
};

std::vector<RenderedRule> RenderHbaRules(const Ruleset& ruleset);

}  // namespace sdb::network::pg::hba
