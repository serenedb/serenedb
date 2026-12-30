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

#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "server/network/auth/scram.hpp"

namespace irs::pg {
namespace {

std::string_view Chars(std::span<const uint8_t> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

std::span<const uint8_t> Bytes(std::string_view text) {
  return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

struct FakeServer {
  std::string salt = "0123456789abcdef";
  int iterations = 4096;
  ScramSecret secret;
  std::string server_nonce = "serverPART9999";
  std::string binding;

  explicit FakeServer(std::string_view password) {
    EXPECT_TRUE(DeriveScramSecret(password, Bytes(salt), iterations, secret));
  }

  std::string First(std::string_view client_first) const {
    const auto bare = client_first.substr(client_first.find("n=,"));
    const auto nonce = bare.substr(bare.find("r=") + 2);
    return "r=" + std::string{nonce} + server_nonce +
           ",s=" + absl::Base64Escape(salt) +
           ",i=" + std::to_string(iterations);
  }

  std::string Final(std::string_view client_first, std::string_view first,
                    std::string_view client_final) const {
    const auto bare = client_first.substr(client_first.find("n=,"));
    const auto gs2 = client_first.substr(0, client_first.find("n=,"));
    const auto proof_at = client_final.find(",p=");
    const auto without_proof = client_final.substr(0, proof_at);
    if (without_proof.substr(2, without_proof.find(",r=") - 2) !=
        absl::Base64Escape(std::string{gs2} + binding)) {
      return "e=channel-bindings-dont-match";
    }
    const auto proof =
      Base64Decode(client_final.substr(proof_at + 3)).value_or("");
    const auto message = std::string{bare} + "," + std::string{first} + "," +
                         std::string{without_proof};
    const auto signature = irs::HmacSha256(secret.stored_key, message);
    ScramKey client_key{};
    for (size_t i = 0; i != kScramKeyLen && i < proof.size(); ++i) {
      client_key[i] = static_cast<uint8_t>(proof[i]) ^ signature[i];
    }
    if (proof.size() != kScramKeyLen ||
        !ConstantTimeEqual(ScramHash(client_key), secret.stored_key)) {
      return "e=invalid-proof";
    }
    return "v=" + absl::Base64Escape(
                    Chars(irs::HmacSha256(secret.server_key, message)));
  }
};

TEST(PgScram, RoundTripSucceeds) {
  FakeServer server{"s3cr3t-pw"};
  ScramClient client{"s3cr3t-pw", {}, {}};
  const auto first = client.ClientFirst(false, false, {});
  ASSERT_TRUE(first);
  ASSERT_TRUE(first->starts_with("n,,n=,r="));
  const auto server_first = server.First(*first);
  std::string error;
  const auto final = client.ServerFirst(server_first, error);
  ASSERT_TRUE(final) << error;
  EXPECT_TRUE(final->starts_with("c=biws,r="));
  const auto server_final = server.Final(*first, server_first, *final);
  ASSERT_TRUE(server_final.starts_with("v=")) << server_final;
  EXPECT_TRUE(client.ServerFinal(server_final, error)) << error;
  EXPECT_TRUE(client.Finished());
  EXPECT_FALSE(client.ChannelBound());
}

TEST(PgScram, ChannelBindingFlags) {
  FakeServer server{"pw"};
  server.binding = "certificate-hash";
  ScramClient bound{"pw", {}, {}};
  const auto first = bound.ClientFirst(true, true, server.binding);
  ASSERT_TRUE(first);
  EXPECT_TRUE(first->starts_with("p=tls-server-end-point,,n=,r="));
  const auto server_first = server.First(*first);
  std::string error;
  const auto final = bound.ServerFirst(server_first, error);
  ASSERT_TRUE(final);
  const auto server_final = server.Final(*first, server_first, *final);
  ASSERT_TRUE(server_final.starts_with("v=")) << server_final;
  EXPECT_TRUE(bound.ServerFinal(server_final, error));
  EXPECT_TRUE(bound.ChannelBound());

  ScramClient capable{"pw", {}, {}};
  const auto declined = capable.ClientFirst(false, true, {});
  ASSERT_TRUE(declined);
  EXPECT_TRUE(declined->starts_with("y,,n=,r="));
  const auto declined_final =
    capable.ServerFirst(server.First(*declined), error);
  ASSERT_TRUE(declined_final);
  EXPECT_TRUE(declined_final->starts_with("c=eSws,r="));
}

TEST(PgScram, PrecomputedKeys) {
  FakeServer server{"never sent"};
  ScramClient client{
    {}, Chars(server.secret.client_key), Chars(server.secret.server_key)};
  const auto first = client.ClientFirst(false, false, {});
  ASSERT_TRUE(first);
  const auto server_first = server.First(*first);
  std::string error;
  const auto final = client.ServerFirst(server_first, error);
  ASSERT_TRUE(final);
  const auto server_final = server.Final(*first, server_first, *final);
  ASSERT_TRUE(server_final.starts_with("v="));
  EXPECT_TRUE(client.ServerFinal(server_final, error));
}

TEST(PgScram, WrongPasswordRejected) {
  FakeServer server{"correct-pw"};
  ScramClient client{"wrong-pw", {}, {}};
  const auto first = client.ClientFirst(false, false, {});
  ASSERT_TRUE(first);
  const auto server_first = server.First(*first);
  std::string error;
  const auto final = client.ServerFirst(server_first, error);
  ASSERT_TRUE(final);
  const auto server_final = server.Final(*first, server_first, *final);
  EXPECT_EQ(server_final, "e=invalid-proof");
  EXPECT_FALSE(client.ServerFinal(server_final, error));
  EXPECT_EQ(error,
            "error received from server in SCRAM exchange: invalid-proof");
}

TEST(PgScram, MalformedServerMessagesRejected) {
  ScramClient client{"pw", {}, {}};
  ASSERT_TRUE(client.ClientFirst(false, false, {}));
  std::string error;
  EXPECT_FALSE(client.ServerFirst("", error));
  EXPECT_EQ(error, "malformed SCRAM message (empty message)");
  EXPECT_FALSE(client.ServerFirst("r=other,s=c2FsdA==,i=1", error));
  EXPECT_EQ(error, "invalid SCRAM response (nonce mismatch)");
  EXPECT_FALSE(client.ServerFinal("v=AAAA", error));
  EXPECT_EQ(error, "malformed SCRAM message (invalid server signature)");

  ScramClient other{"pw", {}, {}};
  const auto first = other.ClientFirst(false, false, {});
  ASSERT_TRUE(first);
  const auto nonce = first->substr(first->find("r=") + 2);
  EXPECT_FALSE(other.ServerFirst("r=" + nonce + "x,s=!!,i=1", error));
  EXPECT_EQ(error, "malformed SCRAM message (invalid salt)");
  EXPECT_FALSE(other.ServerFirst("r=" + nonce + "x,s=c2FsdA==,i=0", error));
  EXPECT_EQ(error, "malformed SCRAM message (invalid iteration count)");
  const auto final =
    other.ServerFirst("r=" + nonce + "x,s=c2FsdA==,i=1", error);
  ASSERT_TRUE(final);
  EXPECT_FALSE(other.ServerFinal("v=AAAA", error));
  EXPECT_EQ(error, "incorrect server signature");
  EXPECT_FALSE(other.ServerFinal("x=1", error));
  EXPECT_EQ(error, "malformed SCRAM message (invalid server signature)");
}

TEST(PgScram, Md5AndHelpers) {
  EXPECT_EQ(BuildMd5Verifier("eph_md5", "md5pw"),
            "md5d8e52850c67d91f23e0f978386689553");
  const uint8_t salt[] = {'s', 'a', 'l', 't'};
  EXPECT_EQ(BuildMd5Response("md5d8e52850c67d91f23e0f978386689553", salt),
            "md566deb3407f372bb5243707c4eedc01da");
  EXPECT_FALSE(Base64Decode("!!"));
  EXPECT_EQ(Base64Decode("YWJj"), "abc");
  const uint8_t a[] = {1, 2};
  const uint8_t b[] = {1, 3};
  EXPECT_TRUE(ConstantTimeEqual(a, a));
  EXPECT_FALSE(ConstantTimeEqual(a, b));
  EXPECT_FALSE(ConstantTimeEqual(a, std::span<const uint8_t>{a, 1}));
  uint8_t random[16] = {};
  EXPECT_TRUE(RandomBytes(random));
  EXPECT_EQ(SaslPrep("plain"), "plain");
}

TEST(PgScram, SaslPrepPreparesPasswordsAsPostgresqlDoes) {
  struct Case {
    std::string_view password;
    std::string_view prepared;
  };
  for (const auto& [password, prepared] : {
         Case{"a\tb\x7f", "a\tb\x7f"},
         Case{"pass\xc2\xa0word", "pass word"},
         Case{"pa\xc2\xadss", "pass"},
         Case{"\xef\xbd\x90\xef\xbd\x81ss", "pass"},
         Case{"\xe2\x85\xa8", "IX"},
         Case{"\xef\xba\x8d"
              "1"
              "\xef\xba\x8f",
              "\xd8\xa7"
              "1"
              "\xd8\xa8"},
         Case{"\xc2\xad", "\xc2\xad"},
         Case{"a\xc2\xa0\xc2\x80", "a\xc2\xa0\xc2\x80"},
         Case{"a\xc2\xa0\xee\x80\x80", "a\xc2\xa0\xee\x80\x80"},
         Case{"a\xc2\xa0\xcd\xb8", "a\xc2\xa0\xcd\xb8"},
         Case{"a\xc2\xa0\xff", "a\xc2\xa0\xff"},
         Case{"\xef\xba\x8d"
              "a",
              "\xef\xba\x8d"
              "a"},
         Case{"\xef\xba\x8d"
              "1",
              "\xef\xba\x8d"
              "1"},
       }) {
    EXPECT_EQ(SaslPrep(password), prepared) << absl::CHexEscape(password);
  }
}

ScramVerifier VerifierOf(std::string_view password, ScramSecret& secret) {
  ScramVerifier verifier{.salt = "0123456789abcdef", .iterations = 4096};
  EXPECT_TRUE(DeriveScramSecret(password, Bytes(verifier.salt),
                                verifier.iterations, secret));
  verifier.stored_key = secret.stored_key;
  verifier.server_key = secret.server_key;
  return verifier;
}

std::string ServerNonce(std::string_view server_first) {
  const auto nonce = server_first.substr(2);
  return std::string{nonce.substr(0, nonce.find(','))};
}

std::string NoBinding() { return {}; }

std::string Binding() { return "certificate-hash"; }

ScramServer::Proof Exchange(ScramServer& server, ScramClient& client, bool bind,
                            std::string& server_final) {
  const auto first = client.ClientFirst(bind, bind, bind ? Binding() : "");
  EXPECT_TRUE(first);
  const auto server_first = server.ClientFirst(
    bind ? ScramClient::kMechanismPlus : ScramClient::kMechanism, *first,
    Binding);
  EXPECT_TRUE(server_first) << server.Error().errmsg;
  std::string error;
  const auto final = client.ServerFirst(server_first.value_or(""), error);
  EXPECT_TRUE(final) << error;
  return server.ClientFinal(final.value_or(""), server_final);
}

TEST(PgScramServer, TheClientProvesThePasswordAndTheServerItsKey) {
  ScramSecret secret;
  ScramServer server{VerifierOf("s3cr3t-pw", secret), false};
  EXPECT_EQ(server.Mechanisms(), std::string_view("SCRAM-SHA-256\0\0", 15));
  ScramClient client{"s3cr3t-pw", {}, {}};
  std::string server_final;
  ASSERT_EQ(Exchange(server, client, false, server_final),
            ScramServer::Proof::Valid);
  EXPECT_EQ(server.ClientKey(), secret.client_key);
  std::string error;
  EXPECT_TRUE(client.ServerFinal(server_final, error)) << error;
}

TEST(PgScramServer, TheClientBindsTheChannel) {
  ScramSecret secret;
  ScramServer server{VerifierOf("pw", secret), true};
  EXPECT_EQ(server.Mechanisms(),
            std::string_view("SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0", 34));
  ScramClient client{"pw", {}, {}};
  std::string server_final;
  ASSERT_EQ(Exchange(server, client, true, server_final),
            ScramServer::Proof::Valid);
  std::string error;
  EXPECT_TRUE(client.ServerFinal(server_final, error)) << error;
  EXPECT_TRUE(client.ChannelBound());
}

TEST(PgScramServer, AWrongPasswordFailsTheProof) {
  ScramSecret secret;
  ScramServer server{VerifierOf("correct-pw", secret), false};
  ScramClient client{"wrong-pw", {}, {}};
  std::string server_final;
  EXPECT_EQ(Exchange(server, client, false, server_final),
            ScramServer::Proof::Invalid);
  EXPECT_TRUE(server_final.empty());
}

TEST(PgScramServer, TheClientNonceIsTheAttributeAfterTheUserName) {
  ScramSecret secret;
  for (const std::string_view first : {
         "n,,n=ar=3Db,r=nonce",
         "n,,n=,r=nonce,x=extension",
         "n,,n=user,r=nonce,",
       }) {
    ScramServer server{VerifierOf("pw", secret), false};
    const auto server_first =
      server.ClientFirst(ScramClient::kMechanism, first, NoBinding);
    ASSERT_TRUE(server_first) << first << ": " << server.Error().errdetail;
    EXPECT_TRUE(ServerNonce(*server_first).starts_with("nonce")) << first;
    EXPECT_GT(ServerNonce(*server_first).size(), 5) << first;
  }
}

TEST(PgScramServer, TheChannelBindingFlagMatchesTheMechanism) {
  struct Case {
    bool tls;
    std::string_view mechanism;
    std::string_view first;
    int code;
    std::string_view message;
  };
  ScramSecret secret;
  for (const auto& [tls, mechanism, first, code, message] : {
         Case{false, ScramClient::kMechanismPlus,
              "p=tls-server-end-point,,n=,r=x", ERRCODE_PROTOCOL_VIOLATION,
              "unsupported SASL mechanism: SCRAM-SHA-256-PLUS"},
         Case{true, ScramClient::kMechanismPlus, "n,,n=,r=x",
              ERRCODE_PROTOCOL_VIOLATION,
              "SCRAM-SHA-256-PLUS selected without channel binding"},
         Case{true, ScramClient::kMechanism, "y,,n=,r=x",
              ERRCODE_PROTOCOL_VIOLATION, "channel binding required"},
         Case{true, ScramClient::kMechanismPlus, "p=tls-unique,,n=,r=x",
              ERRCODE_PROTOCOL_VIOLATION,
              "unsupported SCRAM channel binding type"},
       }) {
    ScramServer server{VerifierOf("pw", secret), tls};
    EXPECT_FALSE(server.ClientFirst(mechanism, first, Binding)) << first;
    EXPECT_EQ(server.Error().errcode, code) << first;
    EXPECT_EQ(server.Error().errmsg, message) << first;
  }
  ScramServer server{VerifierOf("pw", secret), true};
  EXPECT_FALSE(server.ClientFirst(ScramClient::kMechanismPlus,
                                  "p=tls-server-end-point,,n=,r=x", NoBinding));
  EXPECT_EQ(server.Error().errcode, ERRCODE_INTERNAL_ERROR);
  EXPECT_EQ(server.Error().errmsg, "channel binding data unavailable");
}

TEST(PgScramServer, TheFirstMessageFollowsPostgresqlsAttributeRules) {
  struct Case {
    std::string_view first;
    int code;
    std::string_view message;
    std::string_view detail;
  };
  constexpr std::string_view kMalformed = "malformed SCRAM message";
  ScramSecret secret;
  for (const auto& [first, code, message, detail] : {
         Case{"n,,m=extension,n=,r=nonce", ERRCODE_FEATURE_NOT_SUPPORTED,
              "client requires an unsupported SCRAM extension", ""},
         Case{"n,,r=nonce", ERRCODE_PROTOCOL_VIOLATION, kMalformed,
              "Expected attribute \"n\" but found \"'r'\"."},
         Case{"n,,n", ERRCODE_PROTOCOL_VIOLATION, kMalformed,
              "Expected character \"=\" for attribute \"n\"."},
         Case{"n,,n=", ERRCODE_PROTOCOL_VIOLATION, kMalformed,
              "Expected attribute \"r\" but found \"0x00\"."},
         Case{"n,,n=,x=1,r=nonce", ERRCODE_PROTOCOL_VIOLATION, kMalformed,
              "Expected attribute \"r\" but found \"'x'\"."},
         Case{"n,,n=,r=non ce", ERRCODE_PROTOCOL_VIOLATION,
              "non-printable characters in SCRAM nonce", ""},
         Case{"n,,n=,r=nonce,1=x", ERRCODE_PROTOCOL_VIOLATION, kMalformed,
              "Attribute expected, but found invalid character \"'1'\"."},
         Case{"n,,n=,r=nonce,x", ERRCODE_PROTOCOL_VIOLATION, kMalformed,
              "Expected character \"=\" for attribute \"x\"."},
       }) {
    ScramServer server{VerifierOf("pw", secret), false};
    EXPECT_FALSE(server.ClientFirst(ScramClient::kMechanism, first, NoBinding))
      << first;
    EXPECT_EQ(server.Error().errcode, code) << first;
    EXPECT_EQ(server.Error().errmsg, message) << first;
    EXPECT_EQ(server.Error().errdetail, detail) << first;
  }
}

TEST(PgScramServer, TheFinalMessageEchoesTheExchange) {
  ScramSecret secret;
  ScramServer server{VerifierOf("pw", secret), false};
  const auto server_first =
    server.ClientFirst(ScramClient::kMechanism, "n,,n=,r=nonce", NoBinding);
  ASSERT_TRUE(server_first);
  const auto nonce = ServerNonce(*server_first);
  const auto proof = absl::Base64Escape(std::string(kScramKeyLen, '\0'));
  struct Case {
    std::string final;
    std::string_view message;
  };
  for (const auto& [final, message] : {
         Case{"c=biws", "malformed SCRAM message"},
         Case{"c=biws,r=" + nonce + "x,p=" + proof, "SCRAM nonce mismatch"},
         Case{"c=eSws,r=" + nonce + ",p=" + proof,
              "SCRAM channel binding check failed"},
         Case{"c=biws,r=" + nonce + ",p=AAAA", "malformed SCRAM proof"},
       }) {
    std::string server_final;
    EXPECT_EQ(server.ClientFinal(final, server_final),
              ScramServer::Proof::Malformed)
      << final;
    EXPECT_EQ(server.Error().errcode, ERRCODE_PROTOCOL_VIOLATION) << final;
    EXPECT_EQ(server.Error().errmsg, message) << final;
  }
  std::string server_final;
  EXPECT_EQ(
    server.ClientFinal("c=biws,r=" + nonce + ",p=" + proof, server_final),
    ScramServer::Proof::Invalid);
}

TEST(PgScramServer, AClientBoundToAnotherChannelIsRefused) {
  ScramSecret secret;
  ScramServer server{VerifierOf("pw", secret), true};
  ScramClient client{"pw", {}, {}};
  const auto first = client.ClientFirst(true, true, "another-certificate");
  ASSERT_TRUE(first);
  const auto server_first =
    server.ClientFirst(ScramClient::kMechanismPlus, *first, Binding);
  ASSERT_TRUE(server_first) << server.Error().errmsg;
  std::string error;
  const auto final = client.ServerFirst(*server_first, error);
  ASSERT_TRUE(final) << error;
  std::string server_final;
  EXPECT_EQ(server.ClientFinal(*final, server_final),
            ScramServer::Proof::Malformed);
  EXPECT_EQ(server.Error().errcode,
            ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION);
  EXPECT_EQ(server.Error().errmsg, "SCRAM channel binding check failed");
}

TEST(PgScramServer, TheFinalMessageMayCarryExtensionsBeforeTheProof) {
  ScramSecret secret;
  ScramServer server{VerifierOf("pw", secret), false};
  constexpr std::string_view kFirstBare = "n=,r=nonce";
  const auto server_first = server.ClientFirst(
    ScramClient::kMechanism, absl::StrCat("n,,", kFirstBare), NoBinding);
  ASSERT_TRUE(server_first) << server.Error().errmsg;
  const auto without_proof =
    absl::StrCat("c=biws,r=", ServerNonce(*server_first), ",x=extension");
  const auto auth =
    absl::StrCat(kFirstBare, ",", *server_first, ",", without_proof);
  const auto signature = irs::HmacSha256(secret.stored_key, auth);
  std::string proof(kScramKeyLen, '\0');
  for (size_t i = 0; i != kScramKeyLen; ++i) {
    proof[i] = static_cast<char>(secret.client_key[i] ^ signature[i]);
  }
  const auto proof_text = absl::Base64Escape(proof);
  struct Case {
    std::string final;
    std::string_view detail;
  };
  for (const auto& [final, detail] : {
         Case{without_proof, "Attribute expected, but found end of string."},
         Case{absl::StrCat(without_proof, ",p=", proof_text, ",y"),
              "Garbage found at the end of client-final-message."},
       }) {
    ScramServer rejecting{VerifierOf("pw", secret), false};
    const auto first = rejecting.ClientFirst(
      ScramClient::kMechanism, absl::StrCat("n,,", kFirstBare), NoBinding);
    ASSERT_TRUE(first);
    const auto rewritten = absl::StrReplaceAll(
      final, {{ServerNonce(*server_first), ServerNonce(*first)}});
    std::string server_final;
    EXPECT_EQ(rejecting.ClientFinal(rewritten, server_final),
              ScramServer::Proof::Malformed)
      << rewritten;
    EXPECT_EQ(rejecting.Error().errmsg, "malformed SCRAM message") << rewritten;
    EXPECT_EQ(rejecting.Error().errdetail, detail) << rewritten;
  }
  std::string server_final;
  ASSERT_EQ(server.ClientFinal(absl::StrCat(without_proof, ",p=", proof_text),
                               server_final),
            ScramServer::Proof::Valid)
    << server.Error().errmsg;
  EXPECT_EQ(server_final,
            absl::StrCat("v=", absl::Base64Escape(Chars(
                                 irs::HmacSha256(secret.server_key, auth)))));
}

}  // namespace
}  // namespace irs::pg
