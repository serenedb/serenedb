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

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "server/network/pg/handshake.hpp"
#include "server/network/pg/protocol.hpp"
#include "server/network/pg/wire.hpp"

namespace irs::pg {
namespace {

using Step = Handshake::Step;
using Pairs =
  std::initializer_list<std::pair<std::string_view, std::string_view>>;

constexpr std::string_view kScram{"SCRAM-SHA-256\0\0", 15};
constexpr std::string_view kScramPlus{"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0",
                                      34};
constexpr std::string_view kOAuth{"OAUTHBEARER\0\0", 13};

struct Message {
  char type;
  std::string payload;
};

std::string Startup(Pairs parameters) {
  std::string payload;
  for (const auto& [name, value] : parameters) {
    absl::StrAppend(&payload, name, std::string_view{"\0", 1}, value,
                    std::string_view{"\0", 1});
  }
  payload += '\0';
  return payload;
}

std::string Auth(uint32_t code, std::string_view data = {}) {
  std::string payload(4, '\0');
  absl::big_endian::Store32(payload.data(), code);
  payload.append(data);
  return payload;
}

std::string Negotiation(uint32_t version, int32_t unsupported,
                        std::string_view names = {}) {
  std::string payload(8, '\0');
  absl::big_endian::Store32(payload.data(), version);
  absl::big_endian::Store32(payload.data() + 4,
                            static_cast<uint32_t>(unsupported));
  payload.append(names);
  return payload;
}

std::string Parameter(std::string_view name, std::string_view value) {
  return absl::StrCat(name, std::string_view{"\0", 1}, value,
                      std::string_view{"\0", 1});
}

std::string Fields(
  std::initializer_list<std::pair<char, std::string_view>> fields) {
  std::string body;
  for (const auto& [code, value] : fields) {
    body += code;
    absl::StrAppend(&body, value, std::string_view{"\0", 1});
  }
  body += '\0';
  return body;
}

std::string_view SaslData(std::string_view initial) {
  return initial.substr(initial.find('\0') + 1 + 4);
}

struct ScramServer {
  std::string salt = "saltsaltsaltsalt";
  int iterations = 4096;
  ScramSecret secret;
  std::string nonce = "server";

  explicit ScramServer(std::string_view password) {
    EXPECT_TRUE(DeriveScramSecret(
      password, {reinterpret_cast<const uint8_t*>(salt.data()), salt.size()},
      iterations, secret));
  }

  std::string First(std::string_view client_first) const {
    const auto bare = client_first.substr(client_first.find("n=,"));
    return absl::StrCat("r=", bare.substr(bare.find("r=") + 2), nonce,
                        ",s=", absl::Base64Escape(salt), ",i=", iterations);
  }

  std::string Final(std::string_view client_first, std::string_view first,
                    std::string_view client_final) const {
    const auto bare = client_first.substr(client_first.find("n=,"));
    const auto message = absl::StrCat(
      bare, ",", first, ",", client_final.substr(0, client_final.find(",p=")));
    const auto signature = irs::HmacSha256(secret.server_key, message);
    return "v=" +
           absl::Base64Escape(std::string_view{
             reinterpret_cast<const char*>(signature.data()), kScramKeyLen});
  }
};

class HandshakeTest : public ::testing::Test {
 protected:
  static ConnInfo Parse(std::string_view conninfo) {
    return ParseConnInfo(conninfo, false);
  }

  Step Feed(Handshake& shake, char type, std::string_view payload) {
    return shake.On(type, payload, _out);
  }

  std::vector<Message> Sent(bool startup = false) {
    std::string bytes;
    for (const auto piece : _out.Written()) {
      bytes.append(reinterpret_cast<const char*>(piece.data()), piece.size());
    }
    _out.Clear();
    std::vector<Message> messages;
    std::string_view rest{bytes};
    while (!rest.empty()) {
      const auto frame = ParseFrame(
        rest, startup ? FrameKind::Startup : FrameKind::Typed, 1 << 20);
      EXPECT_EQ(frame.status, FrameStatus::Ok);
      if (frame.status != FrameStatus::Ok) {
        break;
      }
      messages.push_back({frame.type, std::string{frame.payload}});
      rest.remove_prefix(frame.consumed);
      startup = false;
    }
    return messages;
  }

  std::string SentPayload() {
    auto messages = Sent();
    EXPECT_EQ(messages.size(), 1);
    return messages.empty() ? std::string{} : std::move(messages[0].payload);
  }

  Step Finish(Handshake& shake) {
    EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
              Step::Continue);
    EXPECT_EQ(Feed(shake, PQ_MSG_PARAMETER_STATUS,
                   Parameter("server_version", "18.6 (Debian)")),
              Step::Continue);
    EXPECT_EQ(Feed(shake, PQ_MSG_BACKEND_KEY_DATA, "12345678"), Step::Continue);
    return Feed(shake, PQ_MSG_READY_FOR_QUERY, "I");
  }

  Step Scram(Handshake& shake, std::string_view password,
             std::string_view mechanisms = kScram) {
    ScramServer server{password};
    EXPECT_EQ(
      Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, mechanisms)),
      Step::Continue);
    const std::string client_first{SaslData(SentPayload())};
    const auto first = server.First(client_first);
    EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST,
                   Auth(kAuthSaslContinue, first)),
              Step::Continue);
    _client_final = SentPayload();
    return Feed(
      shake, PQ_MSG_AUTHENTICATION_REQUEST,
      Auth(kAuthSaslFinal, server.Final(client_first, first, _client_final)));
  }

  duckdb::message::Buffer _out{64, 4096};
  StartupOptions _options;
  std::string _client_final;
};

TEST_F(HandshakeTest, StartupMessage) {
  auto info = Parse(
    "user=u options='-c a=b' fallback_application_name=fb "
    "client_encoding=LATIN1 replication=true");
  _options.options = "-c x=y";
  _options.application_name = "caller";
  Handshake merged{info, info.hosts[0], _options, false, {}, false};
  merged.Start(_out);
  auto messages = Sent(true);
  ASSERT_EQ(messages.size(), 1);
  EXPECT_EQ(StartupCode(messages[0].payload), kProtocol30);
  EXPECT_EQ(messages[0].payload.substr(4),
            Startup({{"user", "u"},
                     {"database", "u"},
                     {"replication", "true"},
                     {"options", "-c a=b -c x=y"},
                     {"application_name", "fb"},
                     {"client_encoding", "LATIN1"}}));

  info = Parse("user=u dbname=d application_name=app min_protocol_version=3.2");
  _options = {.application_name = "caller",
              .replication = "database",
              .client_encoding = "UTF8"};
  Handshake explicit_names{info, info.hosts[0], _options, false, {}, false};
  explicit_names.Start(_out);
  messages = Sent(true);
  ASSERT_EQ(messages.size(), 1);
  EXPECT_EQ(StartupCode(messages[0].payload), kProtocol32);
  EXPECT_EQ(messages[0].payload.substr(4),
            Startup({{"user", "u"},
                     {"database", "d"},
                     {"replication", "database"},
                     {"application_name", "app"},
                     {"client_encoding", "UTF8"}}));

  info = Parse("user=u options=-cx");
  _options = {.application_name = "caller"};
  Handshake fallback{info, info.hosts[0], _options, false, {}, false};
  fallback.Start(_out);
  messages = Sent(true);
  ASSERT_EQ(messages.size(), 1);
  EXPECT_EQ(messages[0].payload.substr(4),
            Startup({{"user", "u"},
                     {"database", "u"},
                     {"options", "-cx"},
                     {"application_name", "caller"},
                     {"client_encoding", "UTF8"}}));
}

TEST_F(HandshakeTest, TrustAndParameters) {
  const auto info = Parse("user=u");
  Handshake shake{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Continue);
  EXPECT_EQ(Feed(shake, PQ_MSG_NOTICE_RESPONSE, Fields({{'M', "hello"}})),
            Step::Continue);
  EXPECT_EQ(
    Feed(shake, PQ_MSG_PARAMETER_STATUS, Parameter("in_hot_standby", "on")),
    Step::Continue);
  EXPECT_EQ(
    Feed(shake, PQ_MSG_PARAMETER_STATUS, Parameter("in_hot_standby", "off")),
    Step::Continue);
  EXPECT_EQ(Feed(shake, PQ_MSG_PARAMETER_STATUS, "broken"), Step::Continue);
  EXPECT_EQ(Feed(shake, PQ_MSG_PARAMETER_STATUS,
                 Parameter("server_version", "18.6 (Debian)")),
            Step::Continue);
  EXPECT_EQ(Feed(shake, PQ_MSG_BACKEND_KEY_DATA, "12345678"), Step::Continue);
  EXPECT_EQ(Feed(shake, PQ_MSG_READY_FOR_QUERY, "I"), Step::Ready);
  EXPECT_EQ(shake.ServerVersion(), 18);
  EXPECT_EQ(shake.Parameter("in_hot_standby"), "off");
  EXPECT_EQ(shake.Parameter("server_version"), "18.6 (Debian)");
  EXPECT_EQ(shake.Parameter("missing"), "");
  EXPECT_EQ(shake.Parameters().size(), 2);
  EXPECT_TRUE(Sent().empty());

  Handshake early{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(
    Feed(early, PQ_MSG_PARAMETER_STATUS, Parameter("server_version", "18")),
    Step::Failed);
  EXPECT_EQ(early.Error().errmsg,
            "expected authentication request from server, but received S");
  Handshake ready{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(ready, PQ_MSG_READY_FOR_QUERY, "I"), Step::Failed);
  EXPECT_EQ(ready.Error().errmsg,
            "expected authentication request from server, but received Z");
  Handshake late{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(late, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Continue);
  EXPECT_EQ(Feed(late, PQ_MSG_DATA_ROW, ""), Step::Failed);
  EXPECT_EQ(late.Error().errmsg,
            "unexpected message from server during startup");
}

TEST_F(HandshakeTest, CleartextAndMd5) {
  const auto info = Parse("user=u password=pw");
  Handshake cleartext{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(cleartext, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthPassword)),
            Step::Continue);
  auto messages = Sent();
  ASSERT_EQ(messages.size(), 1);
  EXPECT_EQ(messages[0].type, PQ_MSG_PASSWORD_MESSAGE);
  EXPECT_EQ(messages[0].payload, std::string("pw\0", 3));
  EXPECT_EQ(Finish(cleartext), Step::Ready);

  Handshake md5{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(md5, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthMd5, "salt")),
            Step::Continue);
  const uint8_t salt[] = {'s', 'a', 'l', 't'};
  EXPECT_EQ(SentPayload(),
            BuildMd5Response(BuildMd5Verifier("u", "pw"), salt) + '\0');
  EXPECT_EQ(Finish(md5), Step::Ready);

  Handshake short_salt{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(
    Feed(short_salt, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthMd5, "s")),
    Step::Failed);
  EXPECT_EQ(short_salt.Error().errmsg,
            "received invalid authentication request");
  Handshake short_request{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(short_request, PQ_MSG_AUTHENTICATION_REQUEST, "ab"),
            Step::Failed);
  EXPECT_EQ(short_request.Error().errmsg,
            "received invalid authentication request");
}

TEST_F(HandshakeTest, MissingPassword) {
  const auto info = Parse("user=u");
  Handshake shake{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthPassword)),
            Step::Failed);
  EXPECT_EQ(shake.Error().errmsg, "fe_sendauth: no password supplied");
  EXPECT_EQ(shake.Error().errcode, ERRCODE_INVALID_PASSWORD);
  EXPECT_EQ(shake.ErrorText(), "fe_sendauth: no password supplied\n");
  EXPECT_EQ(shake.Failure(), Outcome::Stop);
  Handshake sasl{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(sasl, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScram)),
            Step::Failed);
  EXPECT_EQ(sasl.Error().errmsg, "fe_sendauth: no password supplied");
}

TEST_F(HandshakeTest, PasswordFromFile) {
  const auto dir = std::filesystem::temp_directory_path() /
                   ("sdb_handshake_" + std::to_string(::getpid()));
  std::filesystem::create_directories(dir);
  const auto file = dir / "pgpass";
  std::ofstream{file} << "h:5432:d:u:from_file\n";
  ::chmod(file.c_str(), 0600);
  const auto info = Parse("host=h dbname=d user=u passfile=" + file.string());
  Handshake shake{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthPassword)),
            Step::Continue);
  EXPECT_EQ(SentPayload(), std::string("from_file\0", 10));
  std::filesystem::remove_all(dir);
}

TEST_F(HandshakeTest, ScramSha256) {
  const auto info = Parse("user=u password=pw");
  Handshake shake{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Scram(shake, "pw"), Step::Continue);
  EXPECT_TRUE(_client_final.starts_with("c=biws,r="));
  EXPECT_EQ(Finish(shake), Step::Ready);

  Handshake wrong{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Scram(wrong, "other"), Step::Failed);
  EXPECT_EQ(wrong.Error().errmsg, "incorrect server signature");
  EXPECT_EQ(wrong.Error().errcode, ERRCODE_INVALID_PASSWORD);

  Handshake nonce{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(nonce, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScram)),
            Step::Continue);
  Sent();
  EXPECT_EQ(Feed(nonce, PQ_MSG_AUTHENTICATION_REQUEST,
                 Auth(kAuthSaslContinue, "r=other,s=c2FsdA==,i=1")),
            Step::Failed);
  EXPECT_EQ(nonce.Error().errmsg, "invalid SCRAM response (nonce mismatch)");

  for (const uint32_t request : {kAuthSaslContinue, kAuthSaslFinal}) {
    Handshake unexpected{info, info.hosts[0], _options, false, {}, false};
    EXPECT_EQ(
      Feed(unexpected, PQ_MSG_AUTHENTICATION_REQUEST, Auth(request, "v=AAAA")),
      Step::Failed);
    EXPECT_EQ(unexpected.Error().errmsg,
              "fe_sendauth: invalid authentication request from server: "
              "AUTH_REQ_SASL_CONT without AUTH_REQ_SASL");
  }

  Handshake unknown{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(unknown, PQ_MSG_AUTHENTICATION_REQUEST,
                 Auth(kAuthSasl, std::string_view{"FOO\0\0", 5})),
            Step::Failed);
  EXPECT_EQ(unknown.Error().errmsg,
            "none of the server's SASL authentication mechanisms are "
            "supported");
}

TEST_F(HandshakeTest, ScramPlusAndChannelBinding) {
  auto info = Parse("user=u password=pw");
  Handshake plus{info, info.hosts[0], _options, true, "hash", false};
  EXPECT_EQ(
    Feed(plus, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScramPlus)),
    Step::Continue);
  const auto initial = SentPayload();
  EXPECT_TRUE(
    initial.starts_with(std::string_view{"SCRAM-SHA-256-PLUS\0", 19}));
  const std::string client_first{SaslData(initial)};
  EXPECT_TRUE(client_first.starts_with("p=tls-server-end-point,,n=,r="));
  ScramServer server{"pw"};
  const auto first = server.First(client_first);
  EXPECT_EQ(
    Feed(plus, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSaslContinue, first)),
    Step::Continue);
  const auto client_final = SentPayload();
  EXPECT_TRUE(client_final.starts_with(
    "c=" + absl::Base64Escape("p=tls-server-end-point,,hash") + ",r="));
  EXPECT_EQ(
    Feed(plus, PQ_MSG_AUTHENTICATION_REQUEST,
         Auth(kAuthSaslFinal, server.Final(client_first, first, client_final))),
    Step::Continue);
  EXPECT_EQ(Finish(plus), Step::Ready);

  Handshake no_binding{info, info.hosts[0], _options, true, {}, false};
  EXPECT_EQ(Feed(no_binding, PQ_MSG_AUTHENTICATION_REQUEST,
                 Auth(kAuthSasl, kScramPlus)),
            Step::Failed);
  EXPECT_EQ(no_binding.Error().errmsg, "could not get server certificate hash");

  Handshake plain{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(
    Feed(plain, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScramPlus)),
    Step::Failed);
  EXPECT_EQ(plain.Error().errmsg,
            "server offered SCRAM-SHA-256-PLUS authentication over a non-SSL "
            "connection");

  Handshake declined{info, info.hosts[0], _options, true, "hash", false};
  EXPECT_EQ(
    Feed(declined, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScram)),
    Step::Continue);
  EXPECT_TRUE(SaslData(SentPayload()).starts_with("y,,n=,r="));

  info = Parse("user=u password=pw channel_binding=disable");
  Handshake disabled{info, info.hosts[0], _options, true, "hash", false};
  EXPECT_EQ(
    Feed(disabled, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScramPlus)),
    Step::Continue);
  const auto unbound = SentPayload();
  EXPECT_TRUE(unbound.starts_with(std::string_view{"SCRAM-SHA-256\0", 14}));
  EXPECT_TRUE(SaslData(unbound).starts_with("n,,n=,r="));

  info = Parse("user=u password=pw channel_binding=require");
  Handshake required{info, info.hosts[0], _options, true, "hash", false};
  EXPECT_EQ(
    Feed(required, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScram)),
    Step::Failed);
  EXPECT_EQ(required.Error().errmsg,
            "channel binding is required, but server did not offer an "
            "authentication method that supports channel binding");
  Handshake cleartext{info, info.hosts[0], _options, true, "hash", false};
  EXPECT_EQ(Feed(cleartext, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthPassword)),
            Step::Failed);
  EXPECT_EQ(cleartext.Error().errmsg,
            "channel binding required but not supported by server's "
            "authentication request");
  Handshake trust{info, info.hosts[0], _options, true, "hash", false};
  EXPECT_EQ(Feed(trust, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Failed);
  EXPECT_EQ(trust.Error().errmsg,
            "channel binding required, but server authenticated client "
            "without channel binding");
  Handshake bound{info, info.hosts[0], _options, true, "hash", false};
  EXPECT_EQ(Scram(bound, "pw", kScramPlus), Step::Continue);
  EXPECT_EQ(Finish(bound), Step::Ready);
}

TEST_F(HandshakeTest, PrecomputedScramKeys) {
  ScramServer server{"never sent"};
  const auto key = [](const ScramKey& bytes) {
    return absl::Base64Escape(std::string_view{
      reinterpret_cast<const char*>(bytes.data()), bytes.size()});
  };
  const auto info =
    Parse("user=u scram_client_key=" + key(server.secret.client_key) +
          " scram_server_key=" + key(server.secret.server_key));
  _options.require_password = true;
  Handshake shake{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Scram(shake, "never sent"), Step::Continue);
  EXPECT_EQ(Finish(shake), Step::Ready);
}

TEST_F(HandshakeTest, RequireAuth) {
  auto info = Parse("user=u password=pw require_auth=scram-sha-256");
  for (const auto& [request, reason] :
       std::initializer_list<std::pair<uint32_t, std::string_view>>{
         {kAuthPassword, "server requested a cleartext password"},
         {kAuthMd5, "server requested a hashed password"},
         {kAuthGss, "server requested GSSAPI authentication"},
         {kAuthSspi, "server requested SSPI authentication"},
         {42, "server requested an unknown authentication type"}}) {
    Handshake shake{info, info.hosts[0], _options, false, {}, false};
    EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(request)),
              Step::Failed);
    EXPECT_EQ(shake.Error().errmsg,
              absl::StrCat("authentication method requirement "
                           "\"scram-sha-256\" failed: ",
                           reason));
  }
  Handshake scram{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Scram(scram, "pw"), Step::Continue);
  EXPECT_EQ(Finish(scram), Step::Ready);
  Handshake unfinished{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(unfinished, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Failed);
  EXPECT_EQ(unfinished.Error().errmsg,
            "authentication method requirement \"scram-sha-256\" failed: "
            "server did not complete authentication");

  info = Parse("user=u password=pw require_auth=password");
  Handshake sasl{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(sasl, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScram)),
            Step::Failed);
  EXPECT_EQ(sasl.Error().errmsg,
            "authentication method requirement \"password\" failed: server "
            "requested SASL authentication");
  Handshake done{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(done, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthPassword)),
            Step::Continue);
  EXPECT_EQ(Finish(done), Step::Ready);

  info = Parse("user=u password=pw require_auth=oauth");
  Handshake mechanism{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(
    Feed(mechanism, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kScram)),
    Step::Failed);
  EXPECT_EQ(mechanism.Error().errmsg,
            "authentication method requirement \"oauth\" failed: server "
            "requested SCRAM-SHA-256 authentication");

  info = Parse("user=u require_auth=none");
  Handshake none{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Finish(none), Step::Ready);
  info = Parse("user=u require_auth=!password");
  Handshake kerberos{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(kerberos, PQ_MSG_AUTHENTICATION_REQUEST, Auth(1)),
            Step::Failed);
  EXPECT_EQ(kerberos.Error().errmsg,
            "authentication method requirement \"!password\" failed: server "
            "requested an unknown authentication type");
}

TEST_F(HandshakeTest, OAuthBearer) {
  const auto info = Parse("user=u");
  _options.oauth_token = "tok";
  Handshake shake{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kOAuth)),
            Step::Continue);
  const auto initial = SentPayload();
  EXPECT_TRUE(initial.starts_with(std::string_view{"OAUTHBEARER\0", 12}));
  EXPECT_EQ(SaslData(initial),
            "n,,\x01"
            "auth=Bearer tok\x01\x01");
  EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST,
                 Auth(kAuthSaslContinue, R"({"status":"invalid_token"})")),
            Step::Continue);
  EXPECT_EQ(SentPayload(), "\x01");
  EXPECT_EQ(
    Feed(shake, PQ_MSG_ERROR_RESPONSE,
         Fields({{'S', "FATAL"}, {'C', "28000"}, {'M', "OAuth failed"}})),
    Step::Failed);
  EXPECT_EQ(shake.Error().errmsg, "OAuth failed");
  EXPECT_EQ(shake.Failure(), Outcome::NextEncryption);

  Handshake accepted{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(
    Feed(accepted, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kOAuth)),
    Step::Continue);
  EXPECT_EQ(Finish(accepted), Step::Ready);

  Handshake final{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(final, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kOAuth)),
            Step::Continue);
  EXPECT_EQ(Feed(final, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSaslFinal)),
            Step::Failed);
  EXPECT_EQ(final.Error().errmsg,
            "server sent unexpected additional OAuth data");

  _options.oauth_token.clear();
  Handshake no_token{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(
    Feed(no_token, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthSasl, kOAuth)),
    Step::Failed);
  EXPECT_EQ(no_token.Error().errmsg,
            "server requested OAuth authentication, but no bearer token is "
            "available");
}

TEST_F(HandshakeTest, RequirePassword) {
  const auto info = Parse("user=u password=pw");
  _options.require_password = true;
  Handshake trust{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(trust, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Failed);
  EXPECT_EQ(trust.Error().errcode,
            ERRCODE_S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED);
  EXPECT_EQ(trust.Error().errmsg, "password is required");
  EXPECT_FALSE(trust.Error().errdetail.empty());
  EXPECT_FALSE(trust.Error().errhint.empty());
  Handshake password{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(password, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthPassword)),
            Step::Continue);
  EXPECT_EQ(Finish(password), Step::Ready);
}

TEST_F(HandshakeTest, UnsupportedMethods) {
  const auto info = Parse("user=u password=pw");
  for (const auto& [request, message] :
       std::initializer_list<std::pair<uint32_t, std::string_view>>{
         {1, "Kerberos 4 authentication not supported"},
         {2, "Kerberos 5 authentication not supported"},
         {4, "Crypt authentication not supported"},
         {kAuthGss, "GSSAPI authentication not supported"},
         {kAuthGssContinue, "GSSAPI authentication not supported"},
         {kAuthSspi, "SSPI authentication not supported"},
         {42, "authentication method 42 not supported"}}) {
    Handshake shake{info, info.hosts[0], _options, false, {}, false};
    EXPECT_EQ(Feed(shake, PQ_MSG_AUTHENTICATION_REQUEST, Auth(request)),
              Step::Failed);
    EXPECT_EQ(shake.Error().errmsg, message);
    EXPECT_EQ(shake.Error().errcode, ERRCODE_FEATURE_NOT_SUPPORTED);
  }
}

TEST_F(HandshakeTest, ServerErrors) {
  const auto info = Parse("user=u");
  Handshake error{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(
    Feed(error, PQ_MSG_ERROR_RESPONSE,
         Fields({{'S', "FATAL"},
                 {'C', "28P01"},
                 {'M', R"(password authentication failed for user "u")"}})),
    Step::Failed);
  EXPECT_EQ(error.Error().errcode, ERRCODE_INVALID_PASSWORD);
  EXPECT_EQ(error.ErrorText(),
            "FATAL:  password authentication failed for user \"u\"\n");
  EXPECT_EQ(error.Failure(), Outcome::NextEncryption);
  const auto starting = Fields({{'S', "FATAL"},
                                {'C', "57P03"},
                                {'M', "the database system is starting up"}});
  Handshake before{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(before, PQ_MSG_ERROR_RESPONSE, starting), Step::Failed);
  EXPECT_EQ(before.Failure(), Outcome::NextHost);
  Handshake after{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(after, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Continue);
  EXPECT_EQ(Feed(after, PQ_MSG_ERROR_RESPONSE, starting), Step::Failed);
  EXPECT_EQ(after.Failure(), Outcome::Stop);
  Handshake lost{info, info.hosts[0], _options, false, {}, false};
  EXPECT_EQ(lost.Lost(), Step::Failed);
  EXPECT_EQ(lost.Error().errmsg, kServerClosed);
  EXPECT_EQ(lost.Failure(), Outcome::Stop);
}

TEST_F(HandshakeTest, NegotiateProtocolVersion) {
  const auto info = Parse("user=u max_protocol_version=3.2");
  const auto negotiate = [&](std::string_view payload) {
    Handshake shake{info, info.hosts[0], _options, false, {}, false};
    const auto step = Feed(shake, PQ_MSG_NEGOTIATE_PROTOCOL_VERSION, payload);
    return std::pair{step, step == Step::Continue
                             ? std::to_string(shake.ProtocolVersion())
                             : shake.Error().errmsg};
  };
  const auto invalid = [](std::string_view reason) {
    return std::pair{
      Step::Failed,
      absl::StrCat("received invalid protocol negotiation message: ", reason)};
  };
  EXPECT_EQ(negotiate(Negotiation(kProtocol30, 0)),
            std::pair(Step::Continue, std::to_string(kProtocol30)));
  EXPECT_EQ(negotiate(Negotiation(kProtocol30 + 9, 0)),
            invalid("server requested downgrade to a higher-numbered version"));
  EXPECT_EQ(negotiate(Negotiation(2 << 16, 0)),
            invalid("server requested downgrade to pre-3.0 protocol version"));
  EXPECT_EQ(
    negotiate(Negotiation(kProtocol30 + 1, 0)),
    invalid("server requested downgrade to non-existent 3.1 protocol version"));
  EXPECT_EQ(
    negotiate(Negotiation(kProtocol30, -1)),
    invalid("server reported negative number of unsupported parameters"));
  EXPECT_EQ(negotiate(Negotiation(kProtocol32, 0)),
            invalid("server negotiated but asks for no changes"));
  EXPECT_EQ(negotiate("ab"), invalid("message too short"));
  EXPECT_EQ(negotiate(Negotiation(kProtocol32, 1)),
            invalid("message too short"));
  EXPECT_EQ(negotiate(Negotiation(kProtocol32, 1,
                                  std::string_view{"_pq_.thing\0", 11})),
            invalid("server reported an unsupported parameter that was not "
                    "requested (\"_pq_.thing\")"));
  EXPECT_EQ(
    negotiate(Negotiation(kProtocol32, 1, std::string_view{"thing\0", 6})),
    invalid("server reported unsupported parameter name without a \"_pq_.\" "
            "prefix (\"thing\")"));

  const auto strict = Parse("user=u min_protocol_version=3.2");
  Handshake too_old{strict, strict.hosts[0], _options, false, {}, false};
  EXPECT_EQ(Feed(too_old, PQ_MSG_NEGOTIATE_PROTOCOL_VERSION,
                 Negotiation(kProtocol30, 0)),
            Step::Failed);
  EXPECT_EQ(too_old.Error().errmsg,
            "server only supports protocol version 3.0, but "
            "\"min_protocol_version\" was set to 3.2");
}

TEST_F(HandshakeTest, ClientCertificateMode) {
  const auto info = Parse("user=u sslcertmode=require sslcert=/nonexistent");
  Handshake unrequested{info, info.hosts[0], _options, true, {}, false};
  EXPECT_EQ(Feed(unrequested, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Failed);
  EXPECT_EQ(unrequested.Error().errmsg,
            "server did not request an SSL certificate");
  Handshake unsent{info, info.hosts[0], _options, true, {}, true};
  EXPECT_EQ(Feed(unsent, PQ_MSG_AUTHENTICATION_REQUEST, Auth(kAuthOk)),
            Step::Failed);
  EXPECT_EQ(unsent.Error().errmsg,
            "server accepted connection without a valid SSL certificate");
}

TEST(PgHandshake, SessionAttrs) {
  std::vector<ServerParameter> parameters;
  EXPECT_EQ(SessionAttrsQuery(SessionAttrs::Any, parameters), "");
  EXPECT_EQ(SessionAttrsQuery(SessionAttrs::ReadWrite, parameters),
            "SHOW transaction_read_only");
  EXPECT_EQ(SessionAttrsQuery(SessionAttrs::Standby, parameters),
            "SELECT pg_catalog.pg_is_in_recovery()");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::ReadWrite, parameters, "on"),
            "session is read-only");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::ReadWrite, parameters, "off"),
            "");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::ReadOnly, parameters, "off"),
            "session is not read-only");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::Primary, parameters, "t"),
            "server is in hot standby mode");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::Standby, parameters, "f"),
            "server is not in hot standby mode");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::PreferStandby, parameters, "t"),
            "");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::Any, parameters, ""), "");
  StoreParameter(parameters, Parameter("in_hot_standby", "on"));
  StoreParameter(parameters, Parameter("default_transaction_read_only", "off"));
  EXPECT_EQ(SessionAttrsQuery(SessionAttrs::ReadWrite, parameters), "");
  EXPECT_EQ(SessionAttrsQuery(SessionAttrs::Primary, parameters), "");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::ReadWrite, parameters, ""),
            "session is read-only");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::Primary, parameters, ""),
            "server is in hot standby mode");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::Standby, parameters, ""), "");
  StoreParameter(parameters, Parameter("in_hot_standby", "off"));
  EXPECT_EQ(FindParameter(parameters, "in_hot_standby"), "off");
  EXPECT_EQ(SessionAttrsProblem(SessionAttrs::ReadOnly, parameters, ""),
            "session is not read-only");
}

TEST(PgHandshake, IdentityChecksAndSslAnswer) {
  EXPECT_EQ(ServerIdentity({.host = "/tmp", .port = "5432"}, {}),
            R"(connection to server on socket "/tmp/.s.PGSQL.5432" failed)");
  EXPECT_EQ(ServerIdentity({.host = "db", .port = "5"}, "10.0.0.1"),
            R"(connection to server at "db" (10.0.0.1), port 5 failed)");
  EXPECT_EQ(ServerIdentity({.host = "db", .port = "5"}, {}),
            R"(connection to server at "db", port 5 failed)");
  EXPECT_EQ(ServerIdentity({.host = "db", .hostaddr = "1.2.3.4", .port = "5"},
                           "1.2.3.4"),
            R"(connection to server at "1.2.3.4", port 5 failed)");
  EXPECT_EQ(ServerIdentity({.host = "127.0.0.1", .port = "1"}, "127.0.0.1"),
            R"(connection to server at "127.0.0.1", port 1 failed)");
  EXPECT_EQ(CheckConnInfo(ParseConnInfo("", false)), "");
  EXPECT_EQ(CheckConnInfo(ParseConnInfo("sslrootcert=system", false)), "");
  for (const std::string_view mode :
       {"disable", "allow", "prefer", "require", "verify-ca"}) {
    EXPECT_EQ(CheckConnInfo(ParseConnInfo(
                absl::StrCat("sslrootcert=system sslmode=", mode), false)),
              absl::StrCat("weak sslmode \"", mode,
                           "\" may not be used with sslrootcert=system (use "
                           "\"verify-full\")"));
  }
  std::string error;
  EXPECT_EQ(OnSslAnswer('S', SslMode::Require, error), SslAnswer::Tls);
  EXPECT_EQ(OnSslAnswer('N', SslMode::Prefer, error), SslAnswer::Plain);
  EXPECT_TRUE(error.empty());
  for (const auto mode : {SslMode::Allow, SslMode::Require, SslMode::VerifyCa,
                          SslMode::VerifyFull}) {
    error.clear();
    EXPECT_EQ(OnSslAnswer('N', mode, error), SslAnswer::Fail);
    EXPECT_EQ(error, "server does not support SSL, but SSL was required");
  }
  EXPECT_EQ(OnSslAnswer('X', SslMode::Prefer, error), SslAnswer::Fail);
  EXPECT_EQ(error, "received invalid response to SSL negotiation: X");
}

TEST(PgHandshake, ConnectHostsFollowsOutcomes) {
  const auto info = ParseConnInfo("host=a,b sslmode=prefer", false);
  std::vector<std::string> attempts;
  const auto run = [&](std::vector<Outcome> outcomes) {
    attempts.clear();
    size_t next = 0;
    return ConnectHosts(
      info, 1,
      [&](const ConnInfo&, const ConnHost& host, Encryption encryption) {
        attempts.push_back(host.host +
                           (encryption == Encryption::Tls ? "+tls" : ""));
        return next < outcomes.size() ? outcomes[next++] : Outcome::Stop;
      });
  };
  EXPECT_TRUE(run({Outcome::Connected}));
  EXPECT_EQ(attempts, (std::vector<std::string>{"a+tls"}));
  EXPECT_TRUE(run({Outcome::NextEncryption, Outcome::Connected}));
  EXPECT_EQ(attempts, (std::vector<std::string>{"a+tls", "a"}));
  EXPECT_FALSE(run({Outcome::NextEncryption, Outcome::NextEncryption}));
  EXPECT_EQ(attempts, (std::vector<std::string>{"a+tls", "a"}));
  EXPECT_TRUE(run({Outcome::NextHost, Outcome::Connected}));
  EXPECT_EQ(attempts, (std::vector<std::string>{"a+tls", "b+tls"}));
  EXPECT_FALSE(run({Outcome::Stop}));
  EXPECT_EQ(attempts, (std::vector<std::string>{"a+tls"}));
  EXPECT_FALSE(run({Outcome::NextHost, Outcome::NextHost}));
  EXPECT_EQ(attempts, (std::vector<std::string>{"a+tls", "b+tls"}));

  const auto standby = ParseConnInfo(
    "host=a sslmode=disable target_session_attrs=prefer-standby", false);
  attempts.clear();
  EXPECT_FALSE(ConnectHosts(
    standby, 1,
    [&](const ConnInfo& arranged, const ConnHost& host, Encryption) {
      attempts.push_back(host.host +
                         (arranged.target_session_attrs == SessionAttrs::Any
                            ? "/any"
                            : "/standby"));
      return Outcome::NextHost;
    }));
  EXPECT_EQ(attempts, (std::vector<std::string>{"a/standby", "a/any"}));
}

class TlsSettingsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    _dir = std::filesystem::temp_directory_path() /
           ("sdb_tls_settings_" + std::to_string(::getpid()) + "_" +
            ::testing::UnitTest::GetInstance()->current_test_info()->name());
    std::filesystem::create_directories(_dir / ".postgresql");
    if (const char* home = std::getenv("HOME")) {
      _home = home;
    }
    ::setenv("HOME", _dir.c_str(), 1);
  }

  void TearDown() override {
    ::setenv("HOME", _home.c_str(), 1);
    std::filesystem::remove_all(_dir);
  }

  std::string Write(std::string_view name, mode_t mode = 0600) {
    const auto path = _dir / name;
    std::ofstream{path} << "x";
    ::chmod(path.c_str(), mode);
    return path.string();
  }

  static std::string Message(std::string_view conninfo) {
    try {
      (void)MakeTlsSettings(ParseConnInfo(conninfo, false));
    } catch (const SqlException& ex) {
      return ex.Message();
    }
    return {};
  }

  std::filesystem::path _dir;
  std::string _home;
};

TEST_F(TlsSettingsTest, RootCertificate) {
  auto settings = MakeTlsSettings(ParseConnInfo("sslmode=require", false));
  EXPECT_FALSE(settings.verify_peer);
  EXPECT_FALSE(settings.verify_host);
  EXPECT_EQ(Message("sslmode=verify-ca sslrootcert=/nonexistent/root.crt"),
            "root certificate file \"/nonexistent/root.crt\" does not exist\n"
            "Either provide the file, use the system's trusted roots with "
            "sslrootcert=system, or change sslmode to disable server "
            "certificate verification.");
  const auto root = Write(".postgresql/root.crt");
  settings = MakeTlsSettings(ParseConnInfo("sslmode=require", false));
  EXPECT_TRUE(settings.verify_peer);
  EXPECT_EQ(settings.root_cert, root);
  settings = MakeTlsSettings(
    ParseConnInfo("sslmode=verify-full sslcrl=/c.crl sslcrldir=/crls sslsni=0 "
                  "ssl_min_protocol_version=TLSv1.3",
                  false));
  EXPECT_TRUE(settings.verify_host);
  EXPECT_EQ(settings.crl_file, "/c.crl");
  EXPECT_EQ(settings.crl_dir, "/crls");
  EXPECT_FALSE(settings.sni);
  EXPECT_EQ(settings.min_version, 0x0304);
  settings = MakeTlsSettings(ParseConnInfo("sslrootcert=system", false));
  EXPECT_TRUE(settings.verify_peer);
  EXPECT_TRUE(settings.verify_host);
  EXPECT_TRUE(settings.root_cert.empty());
  EXPECT_TRUE(settings.crl_file.empty());
}

TEST_F(TlsSettingsTest, ClientCertificate) {
  const auto cert = Write("client.crt");
  EXPECT_EQ(
    Message("sslcert=" + cert + " sslkey=/nonexistent.key"),
    R"(certificate present, but not private key file "/nonexistent.key")");
  EXPECT_EQ(Message("sslcert=" + cert + " sslkey=" + _dir.string()),
            "private key file \"" + _dir.string() + "\" is not a regular file");
  const auto open_key = Write("open.key", 0644);
  EXPECT_NE(Message("sslcert=" + cert + " sslkey=" + open_key)
              .find("has group or world access"),
            std::string::npos);
  const auto key = Write("client.key");
  auto settings = MakeTlsSettings(ParseConnInfo(
    "sslcert=" + cert + " sslkey=" + key + " sslpassword=pw", false));
  EXPECT_EQ(settings.cert_file, cert);
  EXPECT_EQ(settings.key_file, key);
  EXPECT_EQ(settings.key_password, "pw");
  settings = MakeTlsSettings(ParseConnInfo(
    "sslcert=" + cert + " sslkey=" + key + " sslcertmode=disable", false));
  EXPECT_TRUE(settings.cert_file.empty());
  const auto home_key = Write(".postgresql/postgresql.key");
  settings = MakeTlsSettings(ParseConnInfo("sslcert=" + cert, false));
  EXPECT_EQ(settings.key_file, home_key);
}

}  // namespace
}  // namespace irs::pg
