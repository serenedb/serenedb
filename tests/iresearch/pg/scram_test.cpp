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
#include <gtest/gtest.h>

#include <cstdint>
#include <iresearch/pg/scram.hpp>
#include <string>
#include <string_view>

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
    const auto signature = ScramHmac(secret.stored_key, message);
    ScramKey client_key{};
    for (size_t i = 0; i != kScramKeyLen && i < proof.size(); ++i) {
      client_key[i] = static_cast<uint8_t>(proof[i]) ^ signature[i];
    }
    if (proof.size() != kScramKeyLen ||
        !ConstantTimeEqual(ScramHash(client_key), secret.stored_key)) {
      return "e=invalid-proof";
    }
    return "v=" +
           absl::Base64Escape(Chars(ScramHmac(secret.server_key, message)));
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

}  // namespace
}  // namespace irs::pg
