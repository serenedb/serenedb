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

#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#ifdef __APPLE__
#include <crt_externs.h>
#endif

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/network/pg/conninfo.hpp"

namespace irs::pg {
namespace {

void ExpectInvalid(std::string_view conninfo, std::string_view reason) {
  try {
    (void)ParseConnInfo(conninfo, false);
    ADD_FAILURE() << "accepted: " << conninfo;
  } catch (const SqlException& ex) {
    EXPECT_EQ(ex.Message(), reason) << conninfo;
  }
}

class ConnInfoTest : public ::testing::Test {
 protected:
  void SetUp() override {
    _dir = std::filesystem::temp_directory_path() /
           ("sdb_conninfo_" + std::to_string(::getpid()) + "_" +
            ::testing::UnitTest::GetInstance()->current_test_info()->name());
    std::filesystem::create_directories(_dir);
    std::vector<std::string> names;
#ifdef __APPLE__
    char** environment = *_NSGetEnviron();
#else
    char** environment = environ;
#endif
    for (char** env = environment; *env != nullptr; ++env) {
      const std::string_view entry{*env};
      if (entry.starts_with("PG")) {
        names.emplace_back(entry.substr(0, entry.find('=')));
      }
    }
    for (const auto& name : names) {
      ::unsetenv(name.c_str());
    }
    ::setenv("HOME", _dir.c_str(), 1);
    ::setenv("PGSYSCONFDIR", (_dir / "sysconf").c_str(), 1);
  }

  void TearDown() override { std::filesystem::remove_all(_dir); }

  std::string Write(std::string_view name, std::string_view text,
                    mode_t mode = 0600) {
    const auto path = _dir / name;
    std::filesystem::create_directories(path.parent_path());
    std::ofstream{path} << text;
    ::chmod(path.c_str(), mode);
    return path.string();
  }

  std::filesystem::path _dir;
};

TEST_F(ConnInfoTest, DefaultsToTheUnixSocketDirectory) {
  const auto info = ParseConnInfo("dbname=db user=u", true);
  ASSERT_EQ(info.hosts.size(), 1);
  EXPECT_EQ(info.hosts[0].host, "/tmp");
  EXPECT_EQ(info.hosts[0].port, "5432");
  EXPECT_TRUE(info.hosts[0].IsUnixSocket());
  EXPECT_EQ(info.target_session_attrs, SessionAttrs::Any);
  EXPECT_FALSE(info.load_balance_hosts);
}

TEST_F(ConnInfoTest, UnixAndTcpHosts) {
  const auto info = ParseConnInfo(
    "host=/var/run/postgresql,@abstract,db.example port=1,2,3", true);
  ASSERT_EQ(info.hosts.size(), 3);
  EXPECT_TRUE(info.hosts[0].IsUnixSocket());
  EXPECT_TRUE(info.hosts[1].IsUnixSocket());
  EXPECT_FALSE(info.hosts[2].IsUnixSocket());
  EXPECT_EQ(info.hosts[2].port, "3");
  const auto by_address = ParseConnInfo("host=/tmp hostaddr=127.0.0.1", true);
  EXPECT_FALSE(by_address.hosts[0].IsUnixSocket());
}

TEST_F(ConnInfoTest, SessionAttrsAndLoadBalance) {
  EXPECT_EQ(
    ParseConnInfo("target_session_attrs=read-write", true).target_session_attrs,
    SessionAttrs::ReadWrite);
  EXPECT_EQ(
    ParseConnInfo("target_session_attrs=read-only", true).target_session_attrs,
    SessionAttrs::ReadOnly);
  EXPECT_EQ(
    ParseConnInfo("target_session_attrs=primary", true).target_session_attrs,
    SessionAttrs::Primary);
  EXPECT_EQ(
    ParseConnInfo("target_session_attrs=standby", true).target_session_attrs,
    SessionAttrs::Standby);
  EXPECT_EQ(ParseConnInfo("target_session_attrs=prefer-standby", true)
              .target_session_attrs,
            SessionAttrs::PreferStandby);
  EXPECT_THROW(ParseConnInfo("target_session_attrs=master", true),
               irs::SqlException);
  EXPECT_TRUE(
    ParseConnInfo("load_balance_hosts=random", true).load_balance_hosts);
  EXPECT_FALSE(
    ParseConnInfo("load_balance_hosts=disable", true).load_balance_hosts);
  EXPECT_THROW(ParseConnInfo("load_balance_hosts=sometimes", true),
               irs::SqlException);
}

TEST_F(ConnInfoTest, ArrangeHosts) {
  auto info = ParseConnInfo(
    "host=a,b,c,d,e,f,g,h load_balance_hosts=random "
    "target_session_attrs=prefer-standby",
    true);
  auto first = info;
  ArrangeHosts(first, 1, false);
  auto again = info;
  ArrangeHosts(again, 1, false);
  EXPECT_EQ(first.hosts, again.hosts);
  EXPECT_TRUE(std::is_permutation(first.hosts.begin(), first.hosts.end(),
                                  info.hosts.begin()));
  EXPECT_EQ(first.target_session_attrs, SessionAttrs::PreferStandby);
  auto fallback = info;
  ArrangeHosts(fallback, 1, true);
  EXPECT_EQ(fallback.target_session_attrs, SessionAttrs::Any);
  auto ordered = ParseConnInfo("host=a,b,c", true);
  ArrangeHosts(ordered, 7, false);
  EXPECT_EQ(ordered.hosts[0].host, "a");
  EXPECT_EQ(ordered.hosts[2].host, "c");
}

TEST_F(ConnInfoTest, SslOptions) {
  const auto info = ParseConnInfo(
    "sslmode=verify-ca sslcrl=/c.crl sslcrldir=/crls sslpassword=secret", true);
  EXPECT_EQ(info.sslcrl, "/c.crl");
  EXPECT_EQ(info.sslcrldir, "/crls");
  EXPECT_EQ(info.sslpassword, "secret");
  EXPECT_TRUE(ParseConnInfo("", true).sslcrl.empty());
  const auto crl = Write(".postgresql/root.crl", "");
  EXPECT_EQ(ParseConnInfo("", true).sslcrl, crl);
}

TEST_F(ConnInfoTest, ServiceFromHomeFile) {
  Write(".pg_service.conf",
        "# comment\n[other]\nhost=wrong\n\n[mydb]\n  host=svc.example  \n"
        "port=6543\nuser=svc_user\n[after]\nhost=wrong\n");
  const auto info = ParseConnInfo("service=mydb user=explicit", true);
  EXPECT_EQ(info.hosts[0].host, "svc.example");
  EXPECT_EQ(info.hosts[0].port, "6543");
  EXPECT_EQ(info.user, "explicit");
}

TEST_F(ConnInfoTest, ServiceFromEnvironmentAndSystemFile) {
  Write("sysconf/pg_service.conf", "[sys]\ndbname=sysdb\n");
  ::setenv("PGSERVICE", "sys", 1);
  EXPECT_EQ(ParseConnInfo("", true).dbname, "sysdb");
  ::unsetenv("PGSERVICE");
  const auto file = Write("custom.conf", "[env]\ndbname=envdb\n");
  ::setenv("PGSERVICEFILE", file.c_str(), 1);
  EXPECT_EQ(ParseConnInfo("service=env", true).dbname, "envdb");
  EXPECT_EQ(ParseConnInfo("service=sys", true).dbname, "sysdb");
}

TEST_F(ConnInfoTest, ServiceErrors) {
  EXPECT_THROW(ParseConnInfo("service=missing", true), irs::SqlException);
  Write(".pg_service.conf", "[bad]\nnot a setting\n");
  EXPECT_THROW(ParseConnInfo("service=bad", true), irs::SqlException);
  Write(".pg_service.conf", "[nested]\nservice=other\n");
  EXPECT_THROW(ParseConnInfo("service=nested", true), irs::SqlException);
  Write(".pg_service.conf", "[unknown]\nnosuchoption=1\n");
  EXPECT_THROW(ParseConnInfo("service=unknown", true), irs::SqlException);
}

TEST_F(ConnInfoTest, PasswordFile) {
  Write(".pgpass",
        "# comment\n"
        "other:5432:db:u:wrong\n"
        "db.example:5432:db:u:first\\:part\n"
        "localhost:*:*:u:local\n"
        "*:6000:db:*:any\\\\host\n");
  auto info = ParseConnInfo("host=db.example dbname=db user=u", true);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "first:part");
  info = ParseConnInfo("host=/tmp dbname=db user=u", true);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "local");
  info = ParseConnInfo("host=/var/run/postgresql dbname=db user=u", true);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "local");
  info = ParseConnInfo("host=x port=6000 dbname=db user=someone", true);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "any\\host");
  info = ParseConnInfo("host=localhost user=u", true);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "local");
}

TEST_F(ConnInfoTest, PasswordFileOptionAndPermissions) {
  const auto file = Write("custom.pgpass", "*:*:*:*:from_option\n");
  auto info = ParseConnInfo("host=h dbname=db user=u passfile=" + file, true);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "from_option");
  ::setenv("PGPASSFILE", file.c_str(), 1);
  info = ParseConnInfo("host=h dbname=db user=u", true);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "from_option");
  ::chmod(file.c_str(), 0644);
  EXPECT_EQ(PasswordFromFile(info, info.hosts[0]), "");
}

TEST_F(ConnInfoTest, EnvironmentDefaults) {
  ::setenv("PGHOST", "env.example", 1);
  ::setenv("PGPORT", "6544", 1);
  ::setenv("PGSSLMODE", "require", 1);
  ::setenv("PGUSER", "env_user", 1);
  auto info = ParseConnInfo("dbname=db", true);
  EXPECT_EQ(info.hosts[0].host, "env.example");
  EXPECT_EQ(info.hosts[0].port, "6544");
  EXPECT_EQ(info.sslmode, SslMode::Require);
  EXPECT_EQ(info.user, "env_user");
  info = ParseConnInfo("host=explicit port=1 sslmode=disable user=u", true);
  EXPECT_EQ(info.hosts[0].host, "explicit");
  EXPECT_EQ(info.hosts[0].port, "1");
  EXPECT_EQ(info.sslmode, SslMode::Disable);
  EXPECT_EQ(info.user, "u");
  Write(".pg_service.conf", "[svc]\nport=7000\n");
  EXPECT_EQ(ParseConnInfo("service=svc", true).hosts[0].port, "7000");
}

TEST_F(ConnInfoTest, ServerEnvironmentAndFilesOnlyWithServerDefaults) {
  ::setenv("PGPASSWORD", "env_password", 1);
  ::setenv("PGSERVICE", "svc", 1);
  Write(".pg_service.conf", "[svc]\nport=7000\n");
  Write(".postgresql/postgresql.crt", "");
  Write(".postgresql/postgresql.key", "");
  Write(".pgpass", "*:*:*:*:from_home\n");
  const auto stated = ParseConnInfo("host=h dbname=db user=u", false);
  EXPECT_TRUE(stated.password.empty());
  EXPECT_EQ(stated.hosts[0].port, "5432");
  EXPECT_TRUE(stated.sslcert.empty());
  EXPECT_TRUE(stated.sslkey.empty());
  EXPECT_EQ(PasswordFromFile(stated, stated.hosts[0]), "");
  const auto server = ParseConnInfo("host=h dbname=db user=u", true);
  EXPECT_EQ(server.password, "env_password");
  EXPECT_EQ(server.hosts[0].port, "7000");
  EXPECT_FALSE(server.sslcert.empty());
  EXPECT_FALSE(server.sslkey.empty());
  EXPECT_EQ(PasswordFromFile(server, server.hosts[0]), "from_home");
}

TEST_F(ConnInfoTest, Options) {
  EXPECT_EQ(ParseConnInfo("host=h options='-c work_mem=8MB'", true).options,
            "-c work_mem=8MB");
  ::setenv("PGOPTIONS", "-c geqo=off", 1);
  EXPECT_EQ(ParseConnInfo("host=h", true).options, "-c geqo=off");
  EXPECT_EQ(ParseConnInfo("host=h options=", true).options, "");
}

TEST_F(ConnInfoTest, SystemRootCertDefaultsToVerifyFull) {
  EXPECT_EQ(ParseConnInfo("host=h sslrootcert=system", true).sslmode,
            SslMode::VerifyFull);
  EXPECT_EQ(
    ParseConnInfo("host=h sslrootcert=system sslmode=require", true).sslmode,
    SslMode::Require);
  ::setenv("PGSSLMODE", "verify-ca", 1);
  EXPECT_EQ(ParseConnInfo("host=h sslrootcert=system", true).sslmode,
            SslMode::VerifyCa);
}

TEST_F(ConnInfoTest, EncryptionOrderFollowsSslMode) {
  const auto order = [](std::string_view conninfo) {
    const auto info = ParseConnInfo(conninfo, true);
    const auto span = EncryptionOrder(info, info.hosts[0]);
    return std::vector<Encryption>{span.begin(), span.end()};
  };
  using enum Encryption;
  EXPECT_EQ(order("host=h sslmode=disable"), std::vector{Plain});
  EXPECT_EQ(order("host=h sslmode=allow"), (std::vector{Plain, Tls}));
  EXPECT_EQ(order("host=h sslmode=prefer"), (std::vector{Tls, Plain}));
  EXPECT_EQ(order("host=h sslmode=require"), std::vector{Tls});
  EXPECT_EQ(order("host=h sslmode=verify-full"), std::vector{Tls});
  EXPECT_EQ(order("host=/tmp sslmode=require"), std::vector{Plain});
}

TEST(PgConnInfo, ParsesKeywordValuePairs) {
  const auto info = ParseConnInfo(
    "host=publisher port=6543 user=repl password=secret dbname=source "
    "application_name=app sslmode=require connect_timeout=7",
    false);
  ASSERT_EQ(info.hosts.size(), 1);
  EXPECT_EQ(info.hosts[0].host, "publisher");
  EXPECT_EQ(info.hosts[0].port, "6543");
  EXPECT_EQ(info.user, "repl");
  EXPECT_EQ(info.password, "secret");
  EXPECT_EQ(info.dbname, "source");
  EXPECT_EQ(info.application_name, "app");
  EXPECT_EQ(info.sslmode, SslMode::Require);
  EXPECT_EQ(info.connect_timeout, std::chrono::seconds{7});
}

TEST(PgConnInfo, DefaultsHostAndPort) {
  const auto info = ParseConnInfo("dbname=source", false);
  ASSERT_EQ(info.hosts.size(), 1);
  EXPECT_EQ(info.hosts[0].host, "/tmp");
  EXPECT_EQ(info.hosts[0].port, "5432");
  EXPECT_TRUE(info.user.empty());
  EXPECT_EQ(info.sslmode, SslMode::Prefer);
}

TEST(PgConnInfo, ParsesQuotedValues) {
  const auto info = ParseConnInfo(
    R"(host=publisher password='it\'s a \\secret' dbname = 'my db')", false);
  EXPECT_EQ(info.password, R"(it's a \secret)");
  EXPECT_EQ(info.dbname, "my db");
}

TEST(PgConnInfo, ParsesUri) {
  const auto info = ParseConnInfo(
    "postgresql://repl:p%40ss@pub1:6000,pub2/source?sslmode=verify-full&"
    "application_name=sub",
    false);
  ASSERT_EQ(info.hosts.size(), 2);
  EXPECT_EQ(info.hosts[0].host, "pub1");
  EXPECT_EQ(info.hosts[0].port, "6000");
  EXPECT_EQ(info.hosts[1].host, "pub2");
  EXPECT_EQ(info.hosts[1].port, "5432");
  EXPECT_EQ(info.user, "repl");
  EXPECT_EQ(info.password, "p@ss");
  EXPECT_EQ(info.dbname, "source");
  EXPECT_EQ(info.sslmode, SslMode::VerifyFull);
  EXPECT_EQ(info.application_name, "sub");
}

TEST(PgConnInfo, MatchesPortsToHosts) {
  const auto info =
    ParseConnInfo("host=a,b,c port=1,2,3 hostaddr=1.1.1.1,,", false);
  ASSERT_EQ(info.hosts.size(), 3);
  EXPECT_EQ(info.hosts[1].host, "b");
  EXPECT_EQ(info.hosts[2].port, "3");
  EXPECT_EQ(info.hosts[0].hostaddr, "1.1.1.1");
  EXPECT_TRUE(info.hosts[1].hostaddr.empty());
}

TEST_F(ConnInfoTest, KeywordValueSyntax) {
  const auto info = ParseConnInfo(
    R"(  host = h  user='a b\'c\\' password=x\ y dbname='' )", false);
  EXPECT_EQ(info.hosts[0].host, "h");
  EXPECT_EQ(info.user, R"(a b'c\)");
  EXPECT_EQ(info.password, "x y");
  EXPECT_EQ(info.dbname, "");
  EXPECT_EQ(ParseConnInfo(std::string_view{"user=a\0junk", 11}, false).user,
            "a");
  EXPECT_EQ(ParseConnInfo("requiressl=1", false).sslmode, SslMode::Require);
  EXPECT_EQ(ParseConnInfo("requiressl=0", false).sslmode, SslMode::Prefer);
  ExpectInvalid("host",
                R"(missing "=" after "host" in connection info string)");
  ExpectInvalid("host x=1",
                R"(missing "=" after "host" in connection info string)");
  ExpectInvalid("user='abc",
                "unterminated quoted string in connection info string");
  ExpectInvalid("bogus=1", R"(invalid connection option "bogus")");
}

TEST_F(ConnInfoTest, GivenAsValues) {
  const ConnInfoValue given[] = {
    {"host", "a"},
    {"user", R"(o'n\e two)"},
    {"requiressl", "1"},
    {"host", "b"},
  };
  const auto info = ParseConnInfo(given, false);
  ASSERT_EQ(info.hosts.size(), 1);
  EXPECT_EQ(info.hosts[0].host, "b");
  EXPECT_EQ(info.user, R"(o'n\e two)");
  EXPECT_EQ(info.sslmode, SslMode::Require);
  const ConnInfoValue unknown[] = {{"bogus", "1"}};
  EXPECT_THROW(ParseConnInfo(unknown, false), irs::SqlException);
}

TEST_F(ConnInfoTest, KeywordValuesOfAnyNames) {
  std::vector<ConnInfoValue> found;
  ParseKeywordValues(R"(bogus = 1 secure='a b' bogus=)",
                     [&](std::string_view name, std::string value) {
                       found.emplace_back(name, std::move(value));
                     });
  ASSERT_EQ(found.size(), 3);
  EXPECT_EQ(found[0].name, "bogus");
  EXPECT_EQ(found[0].value, "1");
  EXPECT_EQ(found[1].name, "secure");
  EXPECT_EQ(found[1].value, "a b");
  EXPECT_EQ(found[2].name, "bogus");
  EXPECT_EQ(found[2].value, "");
}

TEST_F(ConnInfoTest, Uri) {
  auto info = ParseConnInfo("postgres://", false);
  ASSERT_EQ(info.hosts.size(), 1);
  EXPECT_EQ(info.hosts[0].host, "/tmp");
  info = ParseConnInfo(
    "postgresql://us%20er@[::1]:6000,h2/db?ssl=true&connect_timeout=5", false);
  EXPECT_EQ(info.user, "us er");
  EXPECT_TRUE(info.password.empty());
  ASSERT_EQ(info.hosts.size(), 2);
  EXPECT_EQ(info.hosts[0].host, "::1");
  EXPECT_EQ(info.hosts[0].port, "6000");
  EXPECT_EQ(info.hosts[1].host, "h2");
  EXPECT_EQ(info.hosts[1].port, "5432");
  EXPECT_EQ(info.dbname, "db");
  EXPECT_EQ(info.sslmode, SslMode::Require);
  EXPECT_EQ(info.connect_timeout, std::chrono::seconds{5});
  info = ParseConnInfo("postgresql://%2Fvar%2Frun%2Fpostgresql/db", false);
  EXPECT_TRUE(info.hosts[0].IsUnixSocket());
  EXPECT_EQ(info.hosts[0].host, "/var/run/postgresql");
  info = ParseConnInfo("postgresql:///db?host=/tmp&port=5433", false);
  EXPECT_EQ(info.hosts[0].host, "/tmp");
  EXPECT_EQ(info.hosts[0].port, "5433");
  info = ParseConnInfo("postgresql://u:@h?dbname=x", false);
  EXPECT_EQ(info.user, "u");
  EXPECT_TRUE(info.password.empty());
  EXPECT_EQ(info.dbname, "x");
  ExpectInvalid("postgresql://[::1",
                R"(end of string reached when looking for matching "]" in )"
                R"(IPv6 host address in URI: "postgresql://[::1")");
  ExpectInvalid(
    "postgresql://[]",
    R"(IPv6 host address may not be empty in URI: "postgresql://[]")");
  ExpectInvalid("postgresql://[::1]x",
                R"(unexpected character "x" at position 19 in URI (expected )"
                R"(":" or "/"): "postgresql://[::1]x")");
  ExpectInvalid("postgresql://h/db?bogus=1",
                R"(invalid URI query parameter: "bogus")");
  ExpectInvalid(
    "postgresql://h/db?sslmode",
    R"(missing key/value separator "=" in URI query parameter: "sslmode")");
  ExpectInvalid(
    "postgresql://h/db?sslmode=a=b",
    R"(extra key/value separator "=" in URI query parameter: "sslmode")");
  ExpectInvalid("postgresql://h/d%2",
                R"(invalid percent-encoded token: "d%2")");
  ExpectInvalid("postgresql://h/d%00",
                R"(forbidden value %00 in percent-encoded value: "d%00")");
  ExpectInvalid("postgresql://h/d b",
                R"(unexpected spaces found in "d b", use percent-encoded )"
                R"(spaces (%20) instead)");
}

TEST_F(ConnInfoTest, ValidatesValues) {
  ExpectInvalid("sslmode=sometimes", R"(invalid sslmode value: "sometimes")");
  ExpectInvalid("channel_binding=maybe",
                R"(invalid channel_binding value: "maybe")");
  ExpectInvalid("sslcertmode=x", R"(invalid sslcertmode value: "x")");
  ExpectInvalid("sslnegotiation=x", R"(invalid sslnegotiation value: "x")");
  ExpectInvalid("sslnegotiation=direct",
                R"(weak sslmode "prefer" may not be used with )"
                R"(sslnegotiation=direct (use "require", "verify-ca", or )"
                R"("verify-full"))");
  EXPECT_EQ(ParseConnInfo("sslnegotiation=direct sslmode=require", false)
              .sslnegotiation,
            SslNegotiation::Direct);
  ExpectInvalid("gssencmode=require",
                R"(gssencmode value "require" invalid when GSSAPI support is )"
                "not compiled in");
  ExpectInvalid("gssencmode=x", R"(invalid gssencmode value: "x")");
  ExpectInvalid("ssl_min_protocol_version=TLSv9",
                R"(invalid "ssl_min_protocol_version" value: "TLSv9")");
  ExpectInvalid(
    "ssl_min_protocol_version=TLSv1.3 ssl_max_protocol_version=TLSv1.2",
    "invalid SSL protocol version range");
  auto info = ParseConnInfo(
    "ssl_min_protocol_version=tlsv1.1 ssl_max_protocol_version=TLSv1.3", false);
  EXPECT_EQ(info.ssl_min_protocol_version, 0x0302);
  EXPECT_EQ(info.ssl_max_protocol_version, 0x0304);
  EXPECT_EQ(ParseConnInfo("", false).ssl_min_protocol_version, 0x0303);
  ExpectInvalid("min_protocol_version=2.0",
                R"(invalid min_protocol_version value: "2.0")");
  ExpectInvalid("min_protocol_version=3.2 max_protocol_version=3.0",
                R"("min_protocol_version" is greater than )"
                R"("max_protocol_version")");
  EXPECT_EQ(ParseConnInfo("", false).max_protocol_version, kProtocol30);
  EXPECT_EQ(
    ParseConnInfo("min_protocol_version=latest", false).max_protocol_version,
    kProtocol32);
  ExpectInvalid("connect_timeout=soon",
                R"(invalid integer value "soon" for connection option )"
                R"("connect_timeout")");
  EXPECT_EQ(ParseConnInfo("connect_timeout=1", false).connect_timeout,
            std::chrono::seconds{2});
  EXPECT_EQ(ParseConnInfo("connect_timeout=-5", false).connect_timeout,
            std::chrono::seconds{0});
  ExpectInvalid("port=abc",
                R"(invalid integer value "abc" for connection option "port")");
  ExpectInvalid("port=70000", R"(invalid port number: "70000")");
  ExpectInvalid("host=a,b port=1,2,3",
                "could not match 3 port numbers to 2 hosts");
  ExpectInvalid("host=a,b hostaddr=1.1.1.1",
                "could not match 2 host names to 1 hostaddr values");
  info = ParseConnInfo(
    "keepalives=0 keepalives_idle=30 keepalives_interval=5 "
    "keepalives_count=-1 tcp_user_timeout=100",
    false);
  EXPECT_FALSE(info.keepalives);
  EXPECT_EQ(info.keepalives_idle, 30);
  EXPECT_EQ(info.keepalives_interval, 5);
  EXPECT_EQ(info.keepalives_count, 0);
  EXPECT_EQ(info.tcp_user_timeout, 100);
  EXPECT_TRUE(ParseConnInfo("", false).keepalives);
  ExpectInvalid("tcp_user_timeout=x",
                R"(invalid integer value "x" for connection option )"
                R"("tcp_user_timeout")");
  info = ParseConnInfo(
    "scram_client_key=AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8= "
    "scram_server_key=Hx4dHBsaGRgXFhUUExIREA8ODQwLCgkIBwYFBAMCAQA=",
    false);
  EXPECT_EQ(info.scram_client_key.size(), 32);
  EXPECT_EQ(info.scram_client_key[1], '\x01');
  EXPECT_EQ(info.scram_server_key[0], '\x1f');
  ExpectInvalid("scram_client_key=@@@", "invalid SCRAM client key");
  ExpectInvalid("scram_server_key=AAEC", "invalid SCRAM server key length: 3");
  EXPECT_TRUE(ParseConnInfo("", false).sslsni);
  EXPECT_FALSE(ParseConnInfo("sslsni=0", false).sslsni);
  EXPECT_EQ(ParseConnInfo("client_encoding=auto", false).client_encoding,
            "UTF8");
  EXPECT_EQ(ParseConnInfo("client_encoding=LATIN1", false).client_encoding,
            "LATIN1");
  EXPECT_EQ(ParseConnInfo("replication=database", false).replication,
            "database");
  EXPECT_EQ(ParseConnInfo("channel_binding=require", false).channel_binding,
            ChannelBinding::Require);
  EXPECT_EQ(ParseConnInfo("sslcertmode=require", false).sslcertmode,
            SslCertMode::Require);
  EXPECT_EQ(ParseConnInfo("", false).sslcertmode, SslCertMode::Allow);
  info = ParseConnInfo(
    "application_name=a fallback_application_name=b requirepeer=postgres",
    false);
  EXPECT_EQ(info.application_name, "a");
  EXPECT_EQ(info.fallback_application_name, "b");
  EXPECT_EQ(info.requirepeer, "postgres");
}

TEST_F(ConnInfoTest, RequireAuth) {
  EXPECT_TRUE(ParseConnInfo("", false).require_auth.text.empty());
  auto require = ParseConnInfo("require_auth=password,md5,scram-sha-256", false)
                   .require_auth;
  EXPECT_TRUE(require.required);
  EXPECT_TRUE(require.Allows(kAuthPassword));
  EXPECT_TRUE(require.Allows(kAuthMd5));
  EXPECT_TRUE(require.Allows(kAuthSasl));
  EXPECT_TRUE(require.Allows(kAuthSaslContinue));
  EXPECT_FALSE(require.Allows(kAuthGss));
  EXPECT_TRUE(require.scram);
  EXPECT_FALSE(require.oauth);
  EXPECT_FALSE(require.Allows(99));
  require = ParseConnInfo("require_auth=!password", false).require_auth;
  EXPECT_FALSE(require.required);
  EXPECT_FALSE(require.Allows(kAuthPassword));
  EXPECT_TRUE(require.Allows(kAuthMd5));
  EXPECT_TRUE(require.Allows(kAuthSaslFinal));
  EXPECT_FALSE(require.Allows(1));
  EXPECT_TRUE(require.scram && require.oauth);
  require = ParseConnInfo("require_auth=none", false).require_auth;
  EXPECT_FALSE(require.required);
  EXPECT_FALSE(require.Allows(kAuthPassword));
  require = ParseConnInfo("require_auth=!none", false).require_auth;
  EXPECT_TRUE(require.required);
  EXPECT_TRUE(require.Allows(kAuthPassword));
  require =
    ParseConnInfo("require_auth=!scram-sha-256,!oauth", false).require_auth;
  EXPECT_FALSE(require.Allows(kAuthSasl));
  EXPECT_TRUE(require.Allows(kAuthMd5));
  require = ParseConnInfo("require_auth=oauth", false).require_auth;
  EXPECT_TRUE(require.Allows(kAuthSasl));
  EXPECT_FALSE(require.scram);
  EXPECT_TRUE(require.oauth);
  require = ParseConnInfo("require_auth=gss,sspi", false).require_auth;
  EXPECT_TRUE(require.Allows(kAuthGss));
  EXPECT_TRUE(require.Allows(kAuthGssContinue));
  EXPECT_TRUE(require.Allows(kAuthSspi));
  ExpectInvalid("require_auth=password,!md5",
                R"(negative require_auth method "!md5" cannot be mixed with )"
                "non-negative methods");
  ExpectInvalid(
    "require_auth=!md5,password",
    R"(require_auth method "password" cannot be mixed with negative methods)");
  ExpectInvalid("require_auth=md5,md5",
                R"(require_auth method "md5" is specified more than once)");
  ExpectInvalid("require_auth=!scram-sha-256,!scram-sha-256",
                R"(require_auth method "!scram-sha-256" is specified more )"
                "than once");
  ExpectInvalid("require_auth=none,none",
                R"(require_auth method "none" is specified more than once)");
  ExpectInvalid("require_auth=bogus", R"(invalid require_auth value: "bogus")");
}

TEST_F(ConnInfoTest, NamesServerFiles) {
  EXPECT_FALSE(NamesServerFiles("host=h user=u password=p"));
  EXPECT_FALSE(NamesServerFiles("host=h sslrootcert=system"));
  for (const std::string_view keyword :
       {"passfile", "service", "sslcert", "sslkey", "sslrootcert", "sslcrl",
        "sslcrldir", "sslkeylogfile"}) {
    EXPECT_TRUE(NamesServerFiles(std::string{keyword} + "=/x")) << keyword;
  }
  EXPECT_TRUE(NamesServerFiles("postgresql://h/db?sslcert=/c"));
  EXPECT_FALSE(NamesServerFiles("host"));
}

TEST_F(ConnInfoTest, RequireSslEnvironment) {
  ::setenv("PGREQUIRESSL", "1", 1);
  EXPECT_EQ(ParseConnInfo("", true).sslmode, SslMode::Require);
  EXPECT_EQ(ParseConnInfo("", false).sslmode, SslMode::Prefer);
  ::setenv("PGSSLMODE", "disable", 1);
  EXPECT_EQ(ParseConnInfo("", true).sslmode, SslMode::Disable);
  EXPECT_EQ(magic_enum::enum_name(SslMode::VerifyCa), "verify-ca");
  EXPECT_EQ(magic_enum::enum_name(SslMode::Allow), "allow");
}

}  // namespace
}  // namespace irs::pg
