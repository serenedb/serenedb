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

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "server/network/http/client.hpp"
#include "server/remote/cloud/aws/sigv4.hpp"
#include "server/remote/cloud/refresh.hpp"

namespace irs::aws {

struct ChainOptions {
  std::string chain;
  std::string profile;
  std::string assume_role_arn;
  std::string external_id;
  std::string web_identity_token_file;
  std::string session_name;
  std::string region;
  http::Proxy proxy;

  bool operator==(const ChainOptions&) const = default;

  template<typename H>
  friend H AbslHashValue(H h, const ChainOptions& options) {
    return H::combine(std::move(h), options.chain, options.profile,
                      options.assume_role_arn, options.external_id,
                      options.web_identity_token_file, options.session_name,
                      options.region, options.proxy);
  }
};

class Provider final : public cloud::Refreshing<Credentials> {
 public:
  explicit Provider(ChainOptions options) : _options{std::move(options)} {}

  const ChainOptions& Options() const noexcept { return _options; }

 protected:
  std::optional<Credentials> Fetch() final;

 private:
  ChainOptions _options;
};

std::shared_ptr<Provider> SharedProvider(const ChainOptions& options);

Provider& DefaultProvider();

std::string ProfileName(std::string_view requested);

std::string ResolveRegion(std::string_view profile);

std::string EndpointUrl(std::string_view service, std::string_view profile);

std::optional<Credentials> Environment();

std::optional<Credentials> ParseCredentialsJson(std::string_view json);

std::optional<Credentials> ParseAssumeRoleXml(std::string_view xml);

}  // namespace irs::aws
