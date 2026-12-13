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

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace irs::pg {

inline constexpr size_t kScramKeyLen = 32;

using ScramKey = std::array<uint8_t, kScramKeyLen>;

struct ScramSecret {
  ScramKey client_key{};
  ScramKey stored_key{};
  ScramKey server_key{};
};

bool RandomBytes(std::span<uint8_t> out);

std::optional<std::string> Base64Decode(std::string_view text);

bool ConstantTimeEqual(std::span<const uint8_t> a, std::span<const uint8_t> b);

std::string SaslPrep(std::string_view password);

ScramKey ScramHmac(std::span<const uint8_t> key, std::string_view message);

ScramKey ScramHash(std::span<const uint8_t> data);

bool DeriveScramSecret(std::string_view password, std::span<const uint8_t> salt,
                       int iterations, ScramSecret& secret);

std::string BuildMd5Verifier(std::string_view username,
                             std::string_view password);

std::string BuildMd5Response(std::string_view stored_md5,
                             std::span<const uint8_t> salt);

class ScramClient {
 public:
  static constexpr std::string_view kMechanism = "SCRAM-SHA-256";
  static constexpr std::string_view kMechanismPlus = "SCRAM-SHA-256-PLUS";

  ScramClient(std::string_view password, std::string_view client_key,
              std::string_view server_key);

  std::optional<std::string> ClientFirst(bool bind_channel,
                                         bool binding_supported,
                                         std::string binding);
  std::optional<std::string> ServerFirst(std::string_view server_first,
                                         std::string& error);
  bool ServerFinal(std::string_view server_final, std::string& error);

  bool ChannelBound() const noexcept { return _bound && _finished; }
  bool Finished() const noexcept { return _finished; }

 private:
  std::string _password;
  std::string _client_key;
  std::string _server_key;
  std::string _client_nonce;
  std::string _client_first_bare;
  std::string _gs2_header;
  std::string _binding;
  std::optional<ScramKey> _expected_server_signature;
  bool _bound = false;
  bool _finished = false;
};

}  // namespace irs::pg
