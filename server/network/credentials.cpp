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
#include <absl/synchronization/mutex.h>
#include <fast_float/fast_float.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#include <openssl/sha.h>

#include <charconv>
#include <cstring>
#include <iresearch/utils/containers/flat_hash_map.hpp>

// SCRAM-SHA-256 crypto (RFC 5802) over OpenSSL -- the same primitives libpq's
// scram-common wraps. SASLprep (RFC 4013) is not applied: ASCII passwords are
// unaffected; non-ASCII normalization is a follow-up.
namespace sdb::network {
namespace {

void Hmac256(std::span<const uint8_t> key, std::string_view msg, uint8_t* out) {
  unsigned int len = 0;
  HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const uint8_t*>(msg.data()), msg.size(), out, &len);
}

std::string Md5Hex(std::string_view data) {
  unsigned char digest[16];
  unsigned int len = 0;
  EVP_Digest(data.data(), data.size(), digest, &len, EVP_md5(), nullptr);
  return absl::BytesToHexString(
    {reinterpret_cast<const char*>(digest), sizeof(digest)});
}

class VerifiedPasswords {
 public:
  VerifiedPasswords() : _keyed{RandomBytes(_key)} {}

  bool Contains(std::string_view user, const ScramVerifier& verifier,
                std::string_view password) {
    if (!_keyed) {
      return false;
    }
    const auto mac = Mac(verifier, password);
    absl::ReaderMutexLock lock{&_mutex};
    const auto it = _macs.find(user);
    return it != _macs.end() && ConstantTimeEqual(it->second, mac);
  }

  void Add(std::string_view user, const ScramVerifier& verifier,
           std::string_view password) {
    if (!_keyed) {
      return;
    }
    const auto mac = Mac(verifier, password);
    absl::MutexLock lock{&_mutex};
    _macs.insert_or_assign(user, mac);
  }

 private:
  using Digest = std::array<uint8_t, kScramKeyLen>;

  Digest Mac(const ScramVerifier& verifier, std::string_view password) const {
    const std::string_view stored_key{
      reinterpret_cast<const char*>(verifier.stored_key.data()),
      verifier.stored_key.size()};
    Digest mac{};
    Hmac256(_key, absl::StrCat(stored_key, password), mac.data());
    return mac;
  }

  Digest _key{};
  bool _keyed;
  absl::Mutex _mutex;
  irs::containers::FlatHashMap<std::string, Digest> _macs
    ABSL_GUARDED_BY(_mutex);
};

VerifiedPasswords& Verified() {
  static VerifiedPasswords gVerified;
  return gVerified;
}

}  // namespace

std::optional<std::string> Base64Decode(std::string_view in) {
  std::string out;
  if (!absl::Base64Unescape(in, &out)) {
    return std::nullopt;
  }
  return out;
}

bool RandomBytes(std::span<uint8_t> out) {
  return RAND_bytes(out.data(), static_cast<int>(out.size())) == 1;
}

std::string SaslPrep(std::string_view password) {
  // ASCII passthrough; full RFC 4013 NFKC normalization is a follow-up.
  return std::string{password};
}

std::optional<ScramVerifier> BuildScramVerifier(std::string_view password) {
  ScramVerifier verifier;
  verifier.iterations = kScramIterations;
  verifier.salt.resize(kScramSaltLen);
  if (!RandomBytes({reinterpret_cast<uint8_t*>(verifier.salt.data()),
                    verifier.salt.size()})) {
    return std::nullopt;
  }
  const std::string prepared = SaslPrep(password);
  uint8_t salted[kScramKeyLen];
  if (PKCS5_PBKDF2_HMAC(
        prepared.data(), static_cast<int>(prepared.size()),
        reinterpret_cast<const unsigned char*>(verifier.salt.data()),
        static_cast<int>(verifier.salt.size()), verifier.iterations,
        EVP_sha256(), kScramKeyLen, salted) != 1) {
    return std::nullopt;
  }
  uint8_t client_key[kScramKeyLen];
  Hmac256({salted, kScramKeyLen}, "Client Key", client_key);
  SHA256(client_key, kScramKeyLen, verifier.stored_key.data());
  Hmac256({salted, kScramKeyLen}, "Server Key", verifier.server_key.data());
  return verifier;
}

ScramVerifier MockScramVerifier(std::string_view username,
                                std::span<const uint8_t> nonce) {
  std::string input{username};
  input.append(reinterpret_cast<const char*>(nonce.data()), nonce.size());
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
  auto salt = Base64Decode(verifier.substr(0, dollar));
  if (!salt) {
    return std::nullopt;
  }
  result.salt = std::move(*salt);
  verifier.remove_prefix(dollar + 1);
  const auto sep = verifier.find(':');
  if (sep == std::string_view::npos) {
    return std::nullopt;
  }
  const auto stored = Base64Decode(verifier.substr(0, sep));
  const auto server = Base64Decode(verifier.substr(sep + 1));
  if (!stored || stored->size() != kScramKeyLen || !server ||
      server->size() != kScramKeyLen) {
    return std::nullopt;
  }
  std::memcpy(result.stored_key.data(), stored->data(), kScramKeyLen);
  std::memcpy(result.server_key.data(), server->data(), kScramKeyLen);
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
  return absl::StrCat(
    "SCRAM-SHA-256$", verifier.iterations, ":",
    absl::Base64Escape(verifier.salt), "$",
    absl::Base64Escape(std::string_view{
      reinterpret_cast<const char*>(verifier.stored_key.data()),
      verifier.stored_key.size()}),
    ":",
    absl::Base64Escape(std::string_view{
      reinterpret_cast<const char*>(verifier.server_key.data()),
      verifier.server_key.size()}));
}

bool ConstantTimeEqual(std::span<const uint8_t> a, std::span<const uint8_t> b) {
  if (a.size() != b.size()) {
    return false;
  }
  uint8_t diff = 0;
  for (size_t i = 0; i < a.size(); ++i) {
    diff |= a[i] ^ b[i];
  }
  return diff == 0;
}

bool VerifyCleartextAgainstScram(const ScramVerifier& verifier,
                                 std::string_view password) {
  const std::string prepared = SaslPrep(password);
  uint8_t salted[kScramKeyLen];
  if (PKCS5_PBKDF2_HMAC(
        prepared.data(), static_cast<int>(prepared.size()),
        reinterpret_cast<const unsigned char*>(verifier.salt.data()),
        static_cast<int>(verifier.salt.size()), verifier.iterations,
        EVP_sha256(), kScramKeyLen, salted) != 1) {
    return false;
  }
  uint8_t client_key[kScramKeyLen];
  Hmac256({salted, kScramKeyLen}, "Client Key", client_key);
  uint8_t computed_stored[kScramKeyLen];
  SHA256(client_key, kScramKeyLen, computed_stored);
  return ConstantTimeEqual({computed_stored, kScramKeyLen},
                           verifier.stored_key);
}

bool VerifyClientProof(const ScramVerifier& verifier,
                       std::string_view auth_message, std::string_view proof) {
  if (proof.size() != kScramKeyLen) {
    return false;
  }
  uint8_t client_signature[kScramKeyLen];
  Hmac256(verifier.stored_key, auth_message, client_signature);
  uint8_t client_key[kScramKeyLen];
  for (int i = 0; i < kScramKeyLen; ++i) {
    client_key[i] = static_cast<uint8_t>(proof[i]) ^ client_signature[i];
  }
  uint8_t computed_stored[kScramKeyLen];
  SHA256(client_key, kScramKeyLen, computed_stored);
  return ConstantTimeEqual({computed_stored, kScramKeyLen},
                           verifier.stored_key);
}

std::array<uint8_t, kScramKeyLen> ScramServerSignature(
  const ScramVerifier& verifier, std::string_view auth_message) {
  std::array<uint8_t, kScramKeyLen> signature{};
  Hmac256(verifier.server_key, auth_message, signature.data());
  return signature;
}

std::optional<ScramClientProof> ScramClientProofFromPassword(
  std::string_view password, std::span<const uint8_t> salt, int iterations,
  std::string_view auth_message) {
  const std::string prepared = SaslPrep(password);
  uint8_t salted[kScramKeyLen];
  if (PKCS5_PBKDF2_HMAC(prepared.data(), static_cast<int>(prepared.size()),
                        salt.data(), static_cast<int>(salt.size()), iterations,
                        EVP_sha256(), kScramKeyLen, salted) != 1) {
    return std::nullopt;
  }
  uint8_t client_key[kScramKeyLen];
  Hmac256({salted, kScramKeyLen}, "Client Key", client_key);
  uint8_t stored_key[kScramKeyLen];
  SHA256(client_key, kScramKeyLen, stored_key);
  uint8_t client_signature[kScramKeyLen];
  Hmac256({stored_key, kScramKeyLen}, auth_message, client_signature);

  ScramClientProof out;
  for (int i = 0; i < kScramKeyLen; ++i) {
    out.client_proof[i] =
      static_cast<uint8_t>(client_key[i] ^ client_signature[i]);
  }
  uint8_t server_key[kScramKeyLen];
  Hmac256({salted, kScramKeyLen}, "Server Key", server_key);
  Hmac256({server_key, kScramKeyLen}, auth_message,
          out.server_signature.data());
  return out;
}

bool IsMd5Verifier(std::string_view s) {
  return s.size() == 35 && s.starts_with("md5") &&
         absl::c_all_of(s.substr(3), [](unsigned char c) {
           return absl::ascii_isxdigit(c);
         });
}

std::string BuildMd5Verifier(std::string_view username,
                             std::string_view password) {
  std::string inner;
  inner.reserve(password.size() + username.size());
  inner.append(password);
  inner.append(username);
  return "md5" + Md5Hex(inner);
}

std::string BuildMd5Response(std::string_view stored_md5,
                             std::span<const uint8_t> salt) {
  // stored_md5 == "md5" + md5_hex(pw+user); the response re-hashes that hex
  // with the per-connection salt, so no plaintext is needed.
  std::string with_salt{stored_md5.substr(3)};
  with_salt.append(reinterpret_cast<const char*>(salt.data()), salt.size());
  return "md5" + Md5Hex(with_salt);
}

bool VerifyCleartextAgainstMd5(std::string_view stored_md5,
                               std::string_view username,
                               std::string_view cleartext) {
  const std::string computed = BuildMd5Verifier(username, cleartext);
  return ConstantTimeEqual(
    {reinterpret_cast<const uint8_t*>(computed.data()), computed.size()},
    {reinterpret_cast<const uint8_t*>(stored_md5.data()), stored_md5.size()});
}

bool VerifyCleartext(const Credential& stored, std::string_view username,
                     std::string_view password, bool cached) {
  if (!stored.scram) {
    return stored.md5 &&
           VerifyCleartextAgainstMd5(*stored.md5, username, password);
  }
  if (cached && Verified().Contains(username, *stored.scram, password)) {
    return true;
  }
  const bool ok = VerifyCleartextAgainstScram(*stored.scram, password);
  if (ok && cached) {
    Verified().Add(username, *stored.scram, password);
  }
  return ok;
}

}  // namespace sdb::network
