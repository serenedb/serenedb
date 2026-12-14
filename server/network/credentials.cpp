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

#include "network/credentials.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>
#include <openssl/sha.h>

#include <cstring>

namespace sdb::network {
namespace {

std::span<const uint8_t> Bytes(std::string_view text) {
  return {reinterpret_cast<const uint8_t*>(text.data()), text.size()};
}

std::string_view Chars(std::span<const uint8_t> bytes) {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

}  // namespace

Sha256Digest Sha256(std::string_view data) {
  Sha256Digest digest{};
  SHA256_CTX sha{};
  SHA256_Init(&sha);
  SHA256_Update(&sha, data.data(), data.size());
  SHA256_Final(digest.data(), &sha);
  return digest;
}

std::optional<ScramVerifier> BuildScramVerifier(std::string_view password) {
  ScramVerifier verifier;
  verifier.iterations = kScramIterations;
  verifier.salt.resize(kScramSaltLen);
  if (!irs::pg::RandomBytes({reinterpret_cast<uint8_t*>(verifier.salt.data()),
                             verifier.salt.size()})) {
    return std::nullopt;
  }
  irs::pg::ScramSecret secret;
  if (!irs::pg::DeriveScramSecret(password, Bytes(verifier.salt),
                                  verifier.iterations, secret)) {
    return std::nullopt;
  }
  verifier.stored_key = secret.stored_key;
  verifier.server_key = secret.server_key;
  return verifier;
}

ScramVerifier MockScramVerifier(std::string_view username,
                                std::span<const uint8_t> nonce) {
  std::string input{username};
  input.append(Chars(nonce));
  uint8_t digest[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const uint8_t*>(input.data()), input.size(), digest);
  static_assert(kScramSaltLen <= SHA256_DIGEST_LENGTH);
  ScramVerifier verifier;
  verifier.iterations = kScramIterations;
  verifier.salt.assign(reinterpret_cast<const char*>(digest), kScramSaltLen);
  return verifier;
}

std::optional<ScramVerifier> ParseScramVerifier(std::string_view verifier) {
  constexpr std::string_view kPrefix = "SCRAM-SHA-256$";
  if (!verifier.starts_with(kPrefix)) {
    return std::nullopt;
  }
  verifier.remove_prefix(kPrefix.size());
  const auto colon = verifier.find(':');
  if (colon == std::string_view::npos) {
    return std::nullopt;
  }
  ScramVerifier result;
  const auto iters = verifier.substr(0, colon);
  if (fast_float::from_chars(iters.data(), iters.data() + iters.size(),
                             result.iterations)
          .ec != std::errc{} ||
      result.iterations <= 0) {
    return std::nullopt;
  }
  verifier.remove_prefix(colon + 1);
  const auto dollar = verifier.find('$');
  if (dollar == std::string_view::npos) {
    return std::nullopt;
  }
  auto salt = irs::pg::Base64Decode(verifier.substr(0, dollar));
  if (!salt) {
    return std::nullopt;
  }
  result.salt = std::move(*salt);
  verifier.remove_prefix(dollar + 1);
  const auto sep = verifier.find(':');
  if (sep == std::string_view::npos) {
    return std::nullopt;
  }
  const auto stored = irs::pg::Base64Decode(verifier.substr(0, sep));
  const auto server = irs::pg::Base64Decode(verifier.substr(sep + 1));
  if (!stored || stored->size() != irs::pg::kScramKeyLen || !server ||
      server->size() != irs::pg::kScramKeyLen) {
    return std::nullopt;
  }
  std::memcpy(result.stored_key.data(), stored->data(), irs::pg::kScramKeyLen);
  std::memcpy(result.server_key.data(), server->data(), irs::pg::kScramKeyLen);
  return result;
}

bool IsScramVerifier(std::string_view s) {
  return ParseScramVerifier(s).has_value();
}

std::optional<std::string> BuildScramVerifierString(std::string_view password) {
  auto verifier = BuildScramVerifier(password);
  if (!verifier) {
    return std::nullopt;
  }
  return ScramVerifierToString(*verifier);
}

std::string ScramVerifierToString(const ScramVerifier& verifier) {
  return absl::StrCat("SCRAM-SHA-256$", verifier.iterations, ":",
                      absl::Base64Escape(verifier.salt), "$",
                      absl::Base64Escape(Chars(verifier.stored_key)), ":",
                      absl::Base64Escape(Chars(verifier.server_key)));
}

bool VerifyCleartextAgainstScram(const ScramVerifier& verifier,
                                 std::string_view password) {
  irs::pg::ScramSecret secret;
  return irs::pg::DeriveScramSecret(password, Bytes(verifier.salt),
                                    verifier.iterations, secret) &&
         irs::pg::ConstantTimeEqual(secret.stored_key, verifier.stored_key);
}

bool VerifyClientProof(const ScramVerifier& verifier,
                       std::string_view auth_message, std::string_view proof) {
  if (proof.size() != irs::pg::kScramKeyLen) {
    return false;
  }
  const auto signature = irs::pg::ScramHmac(verifier.stored_key, auth_message);
  irs::pg::ScramKey client_key{};
  for (size_t i = 0; i != irs::pg::kScramKeyLen; ++i) {
    client_key[i] = static_cast<uint8_t>(proof[i]) ^ signature[i];
  }
  return irs::pg::ConstantTimeEqual(irs::pg::ScramHash(client_key),
                                    verifier.stored_key);
}

irs::pg::ScramKey ScramServerSignature(const ScramVerifier& verifier,
                                       std::string_view auth_message) {
  return irs::pg::ScramHmac(verifier.server_key, auth_message);
}

bool IsMd5Verifier(std::string_view s) {
  return s.size() == 35 && s.starts_with("md5") &&
         absl::c_all_of(s.substr(3), [](unsigned char c) {
           return absl::ascii_isxdigit(c);
         });
}

bool VerifyCleartextAgainstMd5(std::string_view stored_md5,
                               std::string_view username,
                               std::string_view cleartext) {
  const auto computed = irs::pg::BuildMd5Verifier(username, cleartext);
  return irs::pg::ConstantTimeEqual(Bytes(computed), Bytes(stored_md5));
}

bool VerifyCleartext(const Credential& stored, std::string_view username,
                     std::string_view password) {
  if (stored.scram) {
    return VerifyCleartextAgainstScram(*stored.scram, password);
  }
  return !stored.md5.empty() &&
         VerifyCleartextAgainstMd5(stored.md5, username, password);
}

}  // namespace sdb::network
