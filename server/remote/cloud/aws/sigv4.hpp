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

#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <array>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/utils/hash/crypto.hpp"
#include "server/network/http/client.hpp"

namespace irs::aws {

inline constexpr std::string_view kEmptyPayloadHash =
  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
inline constexpr std::string_view kUnsignedPayload = "UNSIGNED-PAYLOAD";

struct Credentials {
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;
  int64_t expiration = 0;

  bool Empty() const noexcept {
    return access_key_id.empty() && secret_access_key.empty();
  }
  bool operator==(const Credentials&) const = default;
};

struct SignInput {
  std::string_view method;
  std::string_view host;
  std::string_view path;
  std::string_view query;
  std::span<const http::Header> headers;
  std::string_view payload_hash;
  std::string_view region;
  std::string_view service;
};

struct Signature {
  std::array<char, 16> datetime;
  std::string authorization;

  std::string_view Datetime() const noexcept {
    return {datetime.data(), datetime.size()};
  }

  template<typename Add>
  void AddHeaders(const Credentials& credentials, std::string_view payload_hash,
                  Add&& add) const {
    add("x-amz-date", Datetime());
    add("x-amz-content-sha256", payload_hash);
    if (!credentials.session_token.empty()) {
      add("x-amz-security-token", std::string_view{credentials.session_token});
    }
    add("Authorization", std::string_view{authorization});
  }
};

class SigningKeys {
 public:
  Digest<Sha256::kDigestSize> Get(std::string_view secret,
                                  std::string_view date,
                                  std::string_view region,
                                  std::string_view service);

 private:
  absl::Mutex _mutex;
  std::string _scope ABSL_GUARDED_BY(_mutex);
  Digest<Sha256::kDigestSize> _key ABSL_GUARDED_BY(_mutex);
};

Signature Sign(const Credentials& credentials, const SignInput& input,
               absl::Time now, SigningKeys* keys);

std::array<char, 2 * Sha256::kDigestSize> PayloadHash(
  std::span<const std::span<const char>> body);

}  // namespace irs::aws
