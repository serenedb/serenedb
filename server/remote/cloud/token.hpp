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

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include "server/network/http/client.hpp"
#include "server/remote/cloud/refresh.hpp"

namespace irs::cloud {

struct Token {
  std::string value;
  int64_t expiration = 0;
};

using TokenSource = Refreshing<Token>;

class StaticToken final : public TokenSource {
 public:
  explicit StaticToken(std::string token) : _token{std::move(token)} {}

 protected:
  std::optional<Token> Fetch() final { return Token{_token, 0}; }

 private:
  std::string _token;
};

http::Options TokenOptions(const http::Options& base);

int ErrcodeForRefusal(const http::Response& response);

Token ParseToken(const http::Response& response, std::string_view source,
                 std::string_view token_field);

http::Response Post(const http::Options& options, std::string_view url,
                    std::string_view content_type, std::string_view body,
                    std::span<const http::Header> headers);

http::Response Get(const http::Options& options, std::string_view url,
                   std::span<const http::Header> headers);

std::string FormEncode(std::string_view value);

std::string SignRs256(std::string_view private_key_pem,
                      std::string_view message);

}  // namespace irs::cloud
