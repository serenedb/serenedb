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

#include <openssl/sha.h>

#include <array>
#include <cstdint>
#include <iresearch/pg/scram.hpp>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace sdb::network {

inline constexpr int kScramIterations = 4096;
inline constexpr size_t kScramSaltLen = 16;

struct Credential {
  std::optional<irs::pg::ScramVerifier> scram;
  std::string md5;
};

class CredentialProvider {
 public:
  virtual ~CredentialProvider() = default;
  virtual std::optional<Credential> LookupCredential(
    std::string_view username) const = 0;
  virtual irs::pg::ScramVerifier MockScram(std::string_view username) const = 0;
};

// Parse "SCRAM-SHA-256$<iters>:<b64 salt>$<b64 StoredKey>:<b64 ServerKey>".
std::optional<irs::pg::ScramVerifier> ParseScramVerifier(
  std::string_view verifier);

// True iff `s` is a well-formed SCRAM-SHA-256 stored verifier (the mirror of
// IsMd5Verifier; recognizes the rolpassword form without needing the struct).
bool IsScramVerifier(std::string_view s);

// Render a verifier back to the PG "SCRAM-SHA-256$..." string (inverse of
// ParseScramVerifier) -- used to store rolpassword on a role.
std::string ScramVerifierToString(const irs::pg::ScramVerifier& verifier);

// Derive a fresh verifier from a cleartext password (random salt, default
// iterations) -- used to hash CREATE/ALTER ROLE ... PASSWORD and by the config
// credential source.
std::optional<irs::pg::ScramVerifier> BuildScramVerifier(
  std::string_view password);

irs::pg::ScramVerifier MockScramVerifier(std::string_view username,
                                         std::span<const uint8_t> nonce);

// Hash a cleartext password straight to the stored SCRAM verifier string
// (BuildScramVerifier + ScramVerifierToString); nullopt on crypto failure. The
// SCRAM twin of BuildMd5Verifier -- plaintext -> stored rolpassword string.
std::optional<std::string> BuildScramVerifierString(std::string_view password);

bool IsMd5Verifier(std::string_view s);

bool VerifyCleartextAgainstMd5(std::string_view stored_md5,
                               std::string_view username,
                               std::string_view cleartext);

using Sha256Digest = std::array<uint8_t, SHA256_DIGEST_LENGTH>;

Sha256Digest Sha256(std::string_view data);

// Verify a cleartext password against a stored SCRAM verifier (derive
// StoredKey, constant-time compare). Lets HTTP Basic auth share the same
// credential store as the pg wire's SCRAM exchange.
bool VerifyCleartextAgainstScram(const irs::pg::ScramVerifier& verifier,
                                 std::string_view password);

bool VerifyCleartext(const Credential& stored, std::string_view username,
                     std::string_view password);

}  // namespace sdb::network
