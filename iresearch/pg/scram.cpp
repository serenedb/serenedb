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

#include "iresearch/pg/scram.hpp"

#include <absl/strings/escaping.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <openssl/sha.h>

#include <cstring>

namespace irs::pg {
namespace {

std::span<const uint8_t> Bytes(std::string_view text) {
  return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

std::string_view Chars(std::span<const uint8_t> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

std::string Md5Hex(std::string_view data) {
  unsigned char digest[16];
  unsigned int length = 0;
  EVP_Digest(data.data(), data.size(), digest, &length, EVP_md5(), nullptr);
  return absl::BytesToHexString(
    {reinterpret_cast<const char*>(digest), sizeof(digest)});
}

std::optional<std::string_view> Attr(std::string_view message, char key) {
  size_t pos = 0;
  while (pos < message.size()) {
    size_t end = message.find(',', pos);
    if (end == std::string_view::npos) {
      end = message.size();
    }
    const auto field = message.substr(pos, end - pos);
    if (field.size() >= 2 && field[0] == key && field[1] == '=') {
      return field.substr(2);
    }
    pos = end + 1;
  }
  return std::nullopt;
}

}  // namespace

bool RandomBytes(std::span<uint8_t> out) {
  return RAND_bytes(out.data(), static_cast<int>(out.size())) == 1;
}

std::optional<std::string> Base64Decode(std::string_view text) {
  std::string out;
  if (!absl::Base64Unescape(text, &out)) {
    return std::nullopt;
  }
  return out;
}

bool ConstantTimeEqual(std::span<const uint8_t> a, std::span<const uint8_t> b) {
  if (a.size() != b.size()) {
    return false;
  }
  uint64_t diff = 0;
  size_t i = 0;
  for (; i + sizeof(diff) <= a.size(); i += sizeof(diff)) {
    uint64_t x;
    uint64_t y;
    std::memcpy(&x, a.data() + i, sizeof(x));
    std::memcpy(&y, b.data() + i, sizeof(y));
    diff |= x ^ y;
    asm volatile("" : "+r"(diff));
  }
  for (; i < a.size(); ++i) {
    diff |= a[i] ^ b[i];
    asm volatile("" : "+r"(diff));
  }
  return diff == 0;
}

std::string SaslPrep(std::string_view password) {
  return std::string{password};
}

ScramKey ScramHmac(std::span<const uint8_t> key, std::string_view message) {
  ScramKey out{};
  unsigned int length = 0;
  HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const uint8_t*>(message.data()), message.size(),
       out.data(), &length);
  return out;
}

ScramKey ScramHash(std::span<const uint8_t> data) {
  ScramKey out{};
  SHA256(data.data(), data.size(), out.data());
  return out;
}

bool DeriveScramSecret(std::string_view password, std::span<const uint8_t> salt,
                       int iterations, ScramSecret& secret) {
  const auto prepared = SaslPrep(password);
  ScramKey salted{};
  if (PKCS5_PBKDF2_HMAC(prepared.data(), static_cast<int>(prepared.size()),
                        salt.data(), static_cast<int>(salt.size()), iterations,
                        EVP_sha256(), static_cast<int>(kScramKeyLen),
                        salted.data()) != 1) {
    return false;
  }
  secret.client_key = ScramHmac(salted, "Client Key");
  secret.stored_key = ScramHash(secret.client_key);
  secret.server_key = ScramHmac(salted, "Server Key");
  return true;
}

std::string BuildMd5Verifier(std::string_view username,
                             std::string_view password) {
  return absl::StrCat("md5", Md5Hex(absl::StrCat(password, username)));
}

std::string BuildMd5Response(std::string_view stored_md5,
                             std::span<const uint8_t> salt) {
  return absl::StrCat("md5",
                      Md5Hex(absl::StrCat(stored_md5.substr(3), Chars(salt))));
}

ScramClient::ScramClient(std::string_view password, std::string_view client_key,
                         std::string_view server_key)
  : _password{password}, _client_key{client_key}, _server_key{server_key} {}

std::optional<std::string> ScramClient::ClientFirst(bool bind_channel,
                                                    bool binding_supported,
                                                    std::string binding) {
  std::array<uint8_t, 18> raw{};
  if (!RandomBytes(raw)) {
    return std::nullopt;
  }
  _client_nonce = absl::Base64Escape(Chars(raw));
  _client_first_bare = absl::StrCat("n=,r=", _client_nonce);
  _bound = bind_channel;
  if (bind_channel) {
    _gs2_header = "p=tls-server-end-point,,";
    _binding = std::move(binding);
  } else {
    _gs2_header = binding_supported ? "y,," : "n,,";
  }
  return absl::StrCat(_gs2_header, _client_first_bare);
}

std::optional<std::string> ScramClient::ServerFirst(
  std::string_view server_first, std::string& error) {
  if (server_first.empty()) {
    error = "malformed SCRAM message (empty message)";
    return std::nullopt;
  }
  const auto nonce = Attr(server_first, 'r');
  if (!nonce || !nonce->starts_with(_client_nonce)) {
    error = "invalid SCRAM response (nonce mismatch)";
    return std::nullopt;
  }
  const auto salt_text = Attr(server_first, 's');
  const auto salt = salt_text ? Base64Decode(*salt_text) : std::nullopt;
  if (!salt) {
    error = "malformed SCRAM message (invalid salt)";
    return std::nullopt;
  }
  const auto iterations_text = Attr(server_first, 'i');
  int iterations = 0;
  if (!iterations_text || !absl::SimpleAtoi(*iterations_text, &iterations) ||
      iterations <= 0) {
    error = "malformed SCRAM message (invalid iteration count)";
    return std::nullopt;
  }
  ScramSecret secret;
  if (_client_key.size() == kScramKeyLen &&
      _server_key.size() == kScramKeyLen) {
    std::memcpy(secret.client_key.data(), _client_key.data(), kScramKeyLen);
    std::memcpy(secret.server_key.data(), _server_key.data(), kScramKeyLen);
    secret.stored_key = ScramHash(secret.client_key);
  } else if (!DeriveScramSecret(_password, Bytes(*salt), iterations, secret)) {
    error = "could not calculate client proof";
    return std::nullopt;
  }
  const auto without_proof =
    absl::StrCat("c=", absl::Base64Escape(absl::StrCat(_gs2_header, _binding)),
                 ",r=", *nonce);
  const auto auth_message =
    absl::StrCat(_client_first_bare, ",", server_first, ",", without_proof);
  const auto signature = ScramHmac(secret.stored_key, auth_message);
  ScramKey proof{};
  for (size_t i = 0; i != kScramKeyLen; ++i) {
    proof[i] = secret.client_key[i] ^ signature[i];
  }
  _expected_server_signature = ScramHmac(secret.server_key, auth_message);
  return absl::StrCat(without_proof, ",p=", absl::Base64Escape(Chars(proof)));
}

bool ScramClient::ServerFinal(std::string_view server_final,
                              std::string& error) {
  if (const auto failure = Attr(server_final, 'e')) {
    error =
      absl::StrCat("error received from server in SCRAM exchange: ", *failure);
    return false;
  }
  const auto signature_text = Attr(server_final, 'v');
  const auto signature =
    signature_text ? Base64Decode(*signature_text) : std::nullopt;
  if (!signature || !_expected_server_signature) {
    error = "malformed SCRAM message (invalid server signature)";
    return false;
  }
  if (!ConstantTimeEqual(Bytes(*signature), *_expected_server_signature)) {
    error = "incorrect server signature";
    return false;
  }
  _finished = true;
  return true;
}

}  // namespace irs::pg
