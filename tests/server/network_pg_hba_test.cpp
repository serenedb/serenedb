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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>

#include "network/pg/hba.h"
#include "network/pg/ident_client.h"
#include "network/pg/ident_map.h"

using namespace sdb::network::pg::hba;

namespace {

asio_ns::ip::address Ip(std::string_view text) {
  return asio_ns::ip::make_address(text);
}

bool NoMembers(std::string_view, std::string_view) { return false; }

Ruleset MustParse(std::string_view text) {
  std::string error;
  auto rs = Parse(text, {}, error);
  EXPECT_TRUE(error.empty()) << error;
  return rs;
}

std::string MustFail(std::string_view text) {
  std::string error;
  Parse(text, {}, error);
  EXPECT_FALSE(error.empty()) << "expected parse failure";
  return error;
}

ClientInfo Ssl(std::string_view ip, std::string_view user,
               std::string_view db) {
  return {.address = Ip(ip), .is_ssl = true, .user = user, .database = db};
}

Method MethodOf(const Ruleset& rs, const ClientInfo& c,
                MembershipFn m = NoMembers) {
  HostLookup host;
  return Decide(rs.rules, c, host, m).method;
}

}  // namespace

TEST(HbaParse, MethodVocabulary) {
  for (const std::string_view method :
       {"trust", "reject", "scram-sha-256", "md5", "password", "ident"}) {
    EXPECT_EQ(MethodName(
                MustParse(absl::StrCat("host all all 0.0.0.0/0 ", method, "\n"))
                  .rules[0]
                  .method),
              method);
  }
  EXPECT_EQ(MustParse("local all all peer\n").rules[0].method, Method::Peer);
  EXPECT_EQ(MustParse("hostssl all all 0.0.0.0/0 cert\n").rules[0].method,
            Method::Cert);
  EXPECT_EQ(MustFail("host all all 0.0.0.0/0 bogus\n"),
            "line 1: invalid authentication method \"bogus\"");
}

TEST(HbaParse, UnbuiltMethodsRefused) {
  for (const std::string_view method : {"gss", "sspi", "pam", "bsd"}) {
    EXPECT_EQ(MustFail(absl::StrCat("host all all 0.0.0.0/0 ", method, "\n")),
              absl::StrCat("line 1: invalid authentication method \"", method,
                           "\": not supported by this build"));
  }
  EXPECT_EQ(MustFail("host all all 0.0.0.0/0 md5 krb_realm=X\n"),
            "line 1: authentication option \"krb_realm\" is only valid for "
            "authentication methods gssapi and sspi");
}

TEST(HbaParse, GssConnTypesParse) {
  MustParse("hostgssenc all all 0.0.0.0/0 trust\n");
  MustParse("hostnogssenc all all 0.0.0.0/0 trust\n");
}

TEST(HbaParse, OptionFieldsParse) {
  MustParse(
    "host all all 0.0.0.0/0 ldap ldapserver=a ldapport=389 ldapbasedn=dc=x\n");
  EXPECT_EQ(MustFail("host all all 0.0.0.0/0 ldap noequals\n"),
            "line 1: authentication option not in name=value format: noequals");
}

TEST(HbaParse, QuotedSpacesAndCommas) {
  auto rs = MustParse("host all \"role name\" 0.0.0.0/0 trust\n");
  ASSERT_EQ(rs.rules.size(), 1u);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "role name", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "role", "d")), Method::ImplicitReject);
}

TEST(HbaParse, DoubledQuoteEscape) {
  auto rs = MustParse("host all \"a\"\"b\" 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "a\"b", "d")), Method::Trust);
}

TEST(HbaParse, HashInQuoteIsLiteral) {
  auto rs = MustParse("host all \"a#b\" 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "a#b", "d")), Method::Trust);
}

TEST(HbaParse, CommaListWithSpaces) {
  auto rs = MustParse("host all alice,  ,bob 0.0.0.0/0 trust\n");
  ASSERT_EQ(rs.rules.size(), 1u);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "alice", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "bob", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "carol", "d")),
            Method::ImplicitReject);
  EXPECT_EQ(MustFail("host all alice ,bob 0.0.0.0/0 trust\n"),
            "line 1: invalid authentication method \"0.0.0.0/0\"");
}

TEST(HbaParse, LineContinuation) {
  auto rs = MustParse("host all all \\\n0.0.0.0/0 trust\n");
  ASSERT_EQ(rs.rules.size(), 1u);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "d")), Method::Trust);
  auto doubled = MustParse("host all a\\\\\nb 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(doubled, Ssl("10.0.0.1", "a\\b", "d")), Method::Trust);
  EXPECT_EQ(MustParse("host all all 0.0.0.0/0 \\\n\\\ntrust\n").rules.size(),
            1u);
}

TEST(HbaParse, RadiusOptions) {
  const auto rs = MustParse(
    "host all all 0.0.0.0/0 radius radiusservers=\"a, \"\"b c\"\"\" "
    "radiussecrets=s radiusports=\"1812,1813\" radiusidentifiers=id\n");
  const auto& radius = rs.rules[0].radius;
  EXPECT_EQ(radius.servers, (std::vector<std::string>{"a", "b c"}));
  EXPECT_EQ(radius.ports, (std::vector<uint16_t>{1812, 1813}));
  EXPECT_EQ(RenderHbaRules(rs)[0].options,
            (std::vector<std::string>{"radiusservers=a,b c", "radiussecrets=s",
                                      "radiusidentifiers=id",
                                      "radiusports=1812,1813"}));
  EXPECT_EQ(MustFail("host all all 0.0.0.0/0 radius radiussecrets=s\n"),
            "line 1: authentication method \"radius\" requires argument "
            "\"radiusservers\" to be set");
  EXPECT_EQ(
    MustFail("host all all 0.0.0.0/0 radius radiusservers=\"a,b,c\" "
             "radiussecrets=\"x,y\"\n"),
    "line 1: the number of RADIUS secrets (2) must be 1 or the same as the "
    "number of RADIUS servers (3)");
  EXPECT_EQ(MustFail("host all all 0.0.0.0/0 radius radiusservers=a "
                     "radiussecrets=s radiusports=0\n"),
            "line 1: invalid RADIUS port number: \"0\"");
  EXPECT_EQ(MustFail("host all all 0.0.0.0/0 radius radiusservers=\"a,\" "
                     "radiussecrets=s\n"),
            "line 1: could not parse RADIUS server list \"a,\"");
  EXPECT_EQ(MustFail("host all all 0.0.0.0/0 md5 radiusservers=a\n"),
            "line 1: authentication option \"radiusservers\" is only valid "
            "for authentication methods radius");
}

TEST(HbaParse, IncludeFiles) {
  const auto dir = std::filesystem::path{::testing::TempDir()} / "hba_include";
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir / "conf.d");
  std::ofstream{dir / "roles"} << "alice\nbob\n";
  std::ofstream{dir / "conf.d" / "b.conf"} << "host all carol 0.0.0.0/0 md5\n";
  std::ofstream{dir / "conf.d" / "a.conf"} << "host all dave 0.0.0.0/0 md5\n";
  std::ofstream{dir / "conf.d" / "skip.txt"} << "host all eve 0.0.0.0/0 md5\n";
  const auto main = (dir / "pg_hba.conf").string();
  std::string error;
  auto rs = Parse(
    "include_if_exists missing.conf\n"
    "host all @roles 0.0.0.0/0 trust\n"
    "include_dir conf.d\n",
    main, error);
  ASSERT_TRUE(error.empty()) << error;
  ASSERT_EQ(rs.rules.size(), 3u);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "bob", "d")), Method::Trust);
  EXPECT_EQ(rs.rules[1].roles[0].value, "dave");
  EXPECT_EQ(rs.files[rs.rules[1].file], (dir / "conf.d" / "a.conf").string());
  EXPECT_EQ(rs.rules[2].roles[0].value, "carol");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "eve", "d")), Method::ImplicitReject);

  Parse("include missing.conf\n", main, error);
  EXPECT_EQ(error, absl::StrCat("line 1: could not open file \"",
                                (dir / "missing.conf").string(),
                                "\": No such file or directory"));
  std::ofstream{dir / "loop.conf"} << "include loop.conf\n";
  error.clear();
  Parse("include loop.conf\n", main, error);
  EXPECT_TRUE(error.ends_with("maximum nesting depth exceeded")) << error;
  std::ofstream{dir / "open.conf"} << "host all all 0.0.0.0/0 trust\n";
  std::filesystem::permissions(dir / "open.conf",
                               std::filesystem::perms::others_write,
                               std::filesystem::perm_options::add);
  error.clear();
  Parse("include open.conf\n", main, error);
  EXPECT_EQ(error, absl::StrCat("line 1: file \"", (dir / "open.conf").string(),
                                "\" is owned by a user other than the server's "
                                "user and root, or every user can write it"));
}

TEST(HbaParse, CaseSensitiveConnTypeAndMethod) {
  EXPECT_TRUE(MustFail("HOST all all 0.0.0.0/0 trust\n").starts_with("line 1"));
  EXPECT_TRUE(MustFail("host all all 0.0.0.0/0 TRUST\n").starts_with("line 1"));
}

TEST(HbaParse, RejectsBadRegex) {
  EXPECT_TRUE(
    MustFail("host \"/[\" all 0.0.0.0/0 trust\n").starts_with("line 1"));
  EXPECT_TRUE(MustFail("host all /( 0.0.0.0/0 trust\n").starts_with("line 1"));
}

TEST(HbaParse, FieldCountErrors) {
  EXPECT_NE(MustFail("host\n").find("database"), std::string::npos);
  EXPECT_NE(MustFail("host all\n").find("role"), std::string::npos);
  EXPECT_NE(MustFail("host all all\n").find("IP address"), std::string::npos);
  EXPECT_NE(MustFail("local all all\n").find("method"), std::string::npos);
}

TEST(HbaMatch, ConnTypeSslDiscrimination) {
  auto rs = MustParse("hostssl all all 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "d")), Method::Trust);
  const ClientInfo nossl{
    .address = Ip("10.0.0.1"), .user = "u", .database = "d"};
  EXPECT_EQ(MethodOf(rs, nossl), Method::ImplicitReject);

  auto any = MustParse("host all all 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(any, nossl), Method::Trust);
}

TEST(HbaMatch, LocalVsHost) {
  auto rs = MustParse("local all all trust\n");
  ClientInfo local{.is_local = true, .user = "u", .database = "d"};
  EXPECT_EQ(MethodOf(rs, local), Method::Trust);
  auto host = MustParse("host all all 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(host, local), Method::ImplicitReject);
}

TEST(HbaMatch, HostGssNeverMatches) {
  auto rs = MustParse("hostgssenc all all 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "d")), Method::ImplicitReject);
  auto nogss = MustParse("hostnogssenc all all 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(nogss, Ssl("10.0.0.1", "u", "d")), Method::Trust);
}

TEST(HbaMatch, CidrV4Masks) {
  auto rs =
    MustParse("host all all 10.0.0.0/8 trust\nhost all all 0.0.0.0/0 reject\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.5.5.5", "u", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("11.0.0.1", "u", "d")), Method::Reject);

  auto h32 = MustParse(
    "host all all 127.0.0.1/32 trust\nhost all all 0.0.0.0/0 reject\n");
  EXPECT_EQ(MethodOf(h32, Ssl("127.0.0.1", "u", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(h32, Ssl("127.0.0.2", "u", "d")), Method::Reject);

  auto h16 = MustParse(
    "host all all 127.0.0.0/16 trust\nhost all all 0.0.0.0/0 reject\n");
  EXPECT_EQ(MethodOf(h16, Ssl("127.0.255.254", "u", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(h16, Ssl("127.1.0.1", "u", "d")), Method::Reject);
}

TEST(HbaMatch, DottedNetmaskColumn) {
  auto rs = MustParse(
    "host all all 127.0.0.0 255.255.255.0 trust\nhost all all 0.0.0.0/0 "
    "reject\n");
  EXPECT_EQ(MethodOf(rs, Ssl("127.0.0.9", "u", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("127.0.1.9", "u", "d")), Method::Reject);
}

TEST(HbaMatch, NonContiguousNetmask) {
  auto rs = MustParse(
    "host all all 127.0.7.0 255.0.255.0 trust\nhost all all 0.0.0.0/0 "
    "reject\n");
  EXPECT_EQ(MethodOf(rs, Ssl("127.99.7.99", "u", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("127.99.8.99", "u", "d")), Method::Reject);
}

TEST(HbaMatch, CidrV6AndFamilyStrict) {
  auto rs = MustParse("host all all 2001:db8::/32 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("2001:db8::1", "u", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "d")), Method::ImplicitReject);
}

TEST(HbaMatch, V4MappedRuleMatchesV4Client) {
  auto rs = MustParse(
    "host all all ::ffff:127.0.0.1/128 reject\n"
    "host all all 0.0.0.0/0 scram-sha-256\n");
  EXPECT_EQ(MethodOf(rs, Ssl("127.0.0.1", "u", "d")), Method::Reject);
  EXPECT_EQ(MethodOf(rs, Ssl("127.0.0.2", "u", "d")), Method::Scram);
  EXPECT_EQ(MethodOf(MustParse("host all all ::0/0 reject\n"),
                     Ssl("10.0.0.1", "u", "d")),
            Method::Reject);
}

TEST(HbaMatch, ResolveHostLooksUpWhatRulesNeed) {
  HostLookup host;
  ResolveHost(MustParse("host all all 0.0.0.0/0 trust\n"), Ip("127.0.0.1"),
              host);
  EXPECT_FALSE(host.named);
  EXPECT_TRUE(host.interfaces.empty());
  ResolveHost(MustParse("host all all samenet trust\n"), Ip("127.0.0.1"), host);
  EXPECT_FALSE(host.named);
  EXPECT_FALSE(host.interfaces.empty());
  ResolveHost(MustParse("host all all db.example.com trust\n"), Ip("127.0.0.1"),
              host);
  EXPECT_TRUE(host.named);
}

TEST(HbaMatch, CanonicalClientAddress) {
  EXPECT_EQ(Canonical(Ip("::ffff:10.0.0.1")).to_string(), "10.0.0.1");
  EXPECT_EQ(Canonical(Ip("fe80::1%1")).to_string(), "fe80::1");
  EXPECT_EQ(Canonical(Ip("2001:db8::1")).to_string(), "2001:db8::1");
}

TEST(HbaMatch, FirstMatchWins) {
  auto rs = MustParse(
    "host all all 127.0.0.5/32 reject\nhost all all 127.0.0.0/8 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("127.0.0.5", "u", "d")), Method::Reject);
  EXPECT_EQ(MethodOf(rs, Ssl("127.0.0.6", "u", "d")), Method::Trust);
}

TEST(HbaMatch, ImplicitReject) {
  auto rs = MustParse("host all all 10.0.0.0/8 trust\n");
  HostLookup host;
  auto d = Decide(rs.rules, Ssl("127.0.0.1", "u", "d"), host, NoMembers);
  EXPECT_EQ(d.method, Method::ImplicitReject);
  EXPECT_EQ(d.rule, nullptr);
}

TEST(HbaMatch, DatabaseKeywords) {
  EXPECT_EQ(MethodOf(MustParse("host sameuser all 0.0.0.0/0 trust\n"),
                     Ssl("10.0.0.1", "alice", "alice")),
            Method::Trust);
  EXPECT_EQ(MethodOf(MustParse("host sameuser all 0.0.0.0/0 trust\n"),
                     Ssl("10.0.0.1", "alice", "postgres")),
            Method::ImplicitReject);

  const auto members = [](std::string_view u, std::string_view g) {
    return u == "alice" && g == "analysts";
  };
  EXPECT_EQ(MethodOf(MustParse("host samerole all 0.0.0.0/0 trust\n"),
                     Ssl("10.0.0.1", "alice", "analysts"), members),
            Method::Trust);

  EXPECT_EQ(MethodOf(MustParse("host replication all 0.0.0.0/0 trust\n"),
                     Ssl("10.0.0.1", "u", "replication")),
            Method::ImplicitReject);
}

TEST(HbaMatch, DatabaseRegex) {
  auto rs = MustParse("host \"/^db_.*\" all 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "db_sales")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "payroll")),
            Method::ImplicitReject);
}

TEST(HbaMatch, RoleGroupAndRegex) {
  const auto members = [](std::string_view u, std::string_view g) {
    return g == "analysts" && (u == "alice" || u == "bob");
  };
  auto rs = MustParse("host all +analysts 0.0.0.0/0 scram-sha-256\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "alice", "d"), members),
            Method::Scram);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "carol", "d"), members),
            Method::ImplicitReject);

  auto re = MustParse("host all /^svc_ 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(re, Ssl("10.0.0.1", "svc_etl", "d")), Method::Trust);
  EXPECT_EQ(MethodOf(re, Ssl("10.0.0.1", "human", "d")),
            Method::ImplicitReject);
}

TEST(HbaMatch, QuotedKeywordIsLiteral) {
  auto rs = MustParse("host \"all\" all 0.0.0.0/0 trust\n");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "all")), Method::Trust);
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "other")),
            Method::ImplicitReject);
}

TEST(HbaMatch, HostnamesAndInterfaces) {
  auto rs = MustParse(
    "host all a db.example.com trust\n"
    "host all b .example.com trust\n"
    "host all c samehost trust\n"
    "host all d samenet trust\n");
  ASSERT_EQ(rs.rules.size(), 4u);
  EXPECT_TRUE(rs.resolves_host);
  HostLookup host{.named = true,
                  .name = "DB.Example.com",
                  .interfaces = {*ParseSubnet("10.1.0.7/16")}};
  const auto method = [&](std::string_view user, std::string_view ip) {
    return Decide(rs.rules, Ssl(ip, user, "d"), host, NoMembers).method;
  };
  EXPECT_EQ(method("a", "10.1.2.3"), Method::Trust);
  EXPECT_EQ(method("b", "10.1.2.3"), Method::Trust);
  EXPECT_EQ(method("c", "10.1.2.3"), Method::ImplicitReject);
  EXPECT_EQ(method("c", "10.1.0.7"), Method::Trust);
  EXPECT_EQ(method("d", "10.1.200.1"), Method::Trust);
  EXPECT_EQ(method("d", "10.2.0.1"), Method::ImplicitReject);
  host.name = "db.example.org";
  EXPECT_EQ(method("a", "10.1.2.3"), Method::ImplicitReject);
}

TEST(HbaDecision, MethodsWithOptions) {
  auto rs = MustParse(
    "hostssl all all 0.0.0.0/0 ldap "
    "ldapurl=\"ldaps://ldap.example.com:1636/dc=example,dc=com?cn?sub\"\n"
    "hostssl all all 0.0.0.0/0 ldap "
    "ldapurl=\"ldap://[::1]/"
    "dc=x??one?(%7c(uid=$username)(mail=$username))\"\n");
  ASSERT_EQ(rs.rules.size(), 2u);
  const auto& ldap = rs.rules[0].ldap;
  EXPECT_EQ(ldap.scheme, "ldaps");
  EXPECT_EQ(ldap.server, "ldap.example.com");
  EXPECT_EQ(ldap.port, 1636);
  EXPECT_EQ(ldap.basedn, "dc=example,dc=com");
  EXPECT_EQ(ldap.search_attribute, "cn");
  EXPECT_EQ(ldap.scope, LdapScope::Subtree);
  const auto& filtered = rs.rules[1].ldap;
  EXPECT_EQ(filtered.server, "::1");
  EXPECT_EQ(filtered.scope, LdapScope::OneLevel);
  EXPECT_EQ(filtered.search_filter, "(|(uid=$username)(mail=$username))");
  EXPECT_EQ(MethodOf(rs, Ssl("10.0.0.1", "u", "d")), Method::Ldap);
  EXPECT_EQ(MustFail("hostssl all all 0.0.0.0/0 ldap "
                     "ldapurl=\"ldap://h/dc=x?cn?sub?(cn=a)\"\n"),
            "line 1: cannot use ldapsearchattribute together with "
            "ldapsearchfilter");
  EXPECT_EQ(MustParse("hostssl all all 0.0.0.0/0 cert\n").rules[0].clientcert,
            ClientCert::VerifyFull);
}

TEST(HbaDecision, LocalIdentRewritesToPeer) {
  auto rs = MustParse("local all all ident\n");
  ASSERT_EQ(rs.rules.size(), 1u);
  EXPECT_EQ(rs.rules[0].method, Method::Peer);
  ClientInfo local{.is_local = true, .user = "u", .database = "d"};
  EXPECT_EQ(MethodOf(rs, local), Method::Peer);
}

TEST(HbaDecision, PeerOnNonLocalIsParseError) {
  EXPECT_TRUE(MustFail("host all all 0.0.0.0/0 peer\n").starts_with("line 1"));
}

TEST(HbaDecision, CertOnNonSslIsParseError) {
  EXPECT_TRUE(MustFail("host all all 0.0.0.0/0 cert\n").starts_with("line 1"));
}

TEST(HbaParse, LocalDashIsLiteralDatabase) {
  auto rs = MustParse("local - all trust\n");
  ASSERT_EQ(rs.rules.size(), 1u);
  ClientInfo local_dash{.is_local = true, .user = "u", .database = "-"};
  ClientInfo local_d{.is_local = true, .user = "u", .database = "d"};
  EXPECT_EQ(MethodOf(rs, local_dash), Method::Trust);
  EXPECT_EQ(MethodOf(rs, local_d), Method::ImplicitReject);
}

TEST(HbaDefault, SuperuserLocalTrustEveryoneElseScram) {
  ASSERT_EQ(SetHbaFromTextString(""), "");
  const auto rs = GetHbaRuleset();
  const std::string_view super = "postgres";

  ClientInfo su_unix{.is_local = true, .user = super, .database = "d"};
  ClientInfo su_loop{
    .address = Ip("127.0.0.1"), .user = super, .database = "d"};
  ClientInfo su_remote{
    .address = Ip("10.0.0.1"), .user = super, .database = "d"};
  EXPECT_EQ(MethodOf(*rs, su_unix), Method::Trust);
  EXPECT_EQ(MethodOf(*rs, su_loop), Method::Trust);
  EXPECT_EQ(MethodOf(*rs, su_remote), Method::Scram);

  ClientInfo bob_unix{.is_local = true, .user = "bob", .database = "d"};
  ClientInfo bob_loop{
    .address = Ip("127.0.0.1"), .user = "bob", .database = "d"};
  ClientInfo bob_remote{
    .address = Ip("10.0.0.1"), .user = "bob", .database = "d"};
  EXPECT_EQ(MethodOf(*rs, bob_unix), Method::Scram);
  EXPECT_EQ(MethodOf(*rs, bob_loop), Method::Scram);
  EXPECT_EQ(MethodOf(*rs, bob_remote), Method::Scram);

  ASSERT_EQ(SetHbaFromTextString("host all all 0.0.0.0/0 reject\n"), "");
  EXPECT_EQ(MethodOf(*GetHbaRuleset(), su_loop), Method::Trust);
  EXPECT_EQ(MethodOf(*GetHbaRuleset(), bob_loop), Method::Reject);
  ASSERT_EQ(SetHbaFromTextString(""), "");
}

TEST(HbaDefault, RulesetWithoutRulesRestoresDefault) {
  ClientInfo su_loop{
    .address = Ip("127.0.0.1"), .user = "postgres", .database = "d"};
  ClientInfo bob_unix{.is_local = true, .user = "bob", .database = "d"};
  ClientInfo bob_loop{
    .address = Ip("127.0.0.1"), .user = "bob", .database = "d"};
  for (const std::string_view text : {"", "# no rules yet\n\n"}) {
    ASSERT_EQ(SetHbaFromTextString("host all all 0.0.0.0/0 reject\n"), "");
    EXPECT_EQ(MethodOf(*GetHbaRuleset(), bob_loop), Method::Reject);
    ASSERT_EQ(SetHbaFromTextString(text), "");
    EXPECT_EQ(MethodOf(*GetHbaRuleset(), su_loop), Method::Trust);
    EXPECT_EQ(MethodOf(*GetHbaRuleset(), bob_unix), Method::Scram);
    EXPECT_EQ(MethodOf(*GetHbaRuleset(), bob_loop), Method::Scram);
  }
}

TEST(IdentMap, ParseErrors) {
  std::string error;
  ParseIdent("map sys\n", {}, error);
  EXPECT_EQ(error, "line 1: missing entry at end of line");
  error.clear();
  ParseIdent("map a,b pg\n", {}, error);
  EXPECT_EQ(error, "line 1: multiple values in ident field");
}

TEST(IdentMap, UserMaps) {
  const auto members = [](std::string_view u, std::string_view g) {
    return u == "reporter" && g == "readers";
  };
  ASSERT_EQ(SetIdentFromTextString("office alice bob\n"
                                   "office /^(.*)@example\\.com$ \\1\n"
                                   "office /^admin-.*$ all\n"
                                   "office carl +readers\n"
                                   "office /^svc-(.*)$ /^svc_\n"
                                   "office /^nocap$ \\1\n"),
            "");
  EXPECT_TRUE(CheckUserMap("", "alice", "alice", members));
  EXPECT_FALSE(CheckUserMap("", "alice", "bob", members));
  EXPECT_TRUE(CheckUserMap("office", "bob", "alice", members));
  EXPECT_FALSE(CheckUserMap("office", "alice", "alice", members));
  EXPECT_TRUE(CheckUserMap("office", "dan", "dan@example.com", members));
  EXPECT_FALSE(CheckUserMap("office", "dan", "eve@example.com", members));
  EXPECT_TRUE(CheckUserMap("office", "anyone", "admin-1", members));
  EXPECT_TRUE(CheckUserMap("office", "reporter", "carl", members));
  EXPECT_FALSE(CheckUserMap("office", "writer", "carl", members));
  EXPECT_TRUE(CheckUserMap("office", "svc_etl", "svc-x", members));
  EXPECT_FALSE(CheckUserMap("office", "\\1", "nocap", members));
  EXPECT_FALSE(CheckUserMap("other", "bob", "alice", members));
  ASSERT_EQ(SetIdentFromTextString(""), "");
}

TEST(IdentProtocol, ParsesResponses) {
  EXPECT_EQ(sdb::network::pg::ParseIdentResponse(
              "6193, 23 : USERID : UNIX : stjohns\r\n"),
            "stjohns");
  EXPECT_EQ(
    sdb::network::pg::ParseIdentResponse("6195, 23 : ERROR : NO-USER\r\n"), "");
  EXPECT_EQ(sdb::network::pg::ParseIdentResponse("6193, 23 : USERID\r\n"), "");
  EXPECT_EQ(sdb::network::pg::ParseIdentResponse("no crlf"), "");
}
