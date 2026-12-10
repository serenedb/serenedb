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

#include "network/http/auth.h"

#include <absl/strings/match.h>

#include <yaclib/coro/coro.hpp>

namespace sdb::network::http {
namespace {

// "Basic dXNlcjpwYXNz" -> scheme + payload; scheme match is case-insensitive
// (RFC 9110 11.1), payload keeps its exact bytes.
bool TakeScheme(std::string_view& header, std::string_view scheme) {
  if (header.size() <= scheme.size() ||
      !absl::EqualsIgnoreCase(header.substr(0, scheme.size()), scheme) ||
      header[scheme.size()] != ' ') {
    return false;
  }
  header.remove_prefix(scheme.size() + 1);
  while (header.starts_with(' ')) {
    header.remove_prefix(1);
  }
  return true;
}

}  // namespace

std::string DecodeAuthorization(std::string_view authorization) {
  if (!TakeScheme(authorization, "Basic") &&
      !TakeScheme(authorization, "ApiKey") &&
      !TakeScheme(authorization, "Bearer")) {
    return {};
  }
  return Base64Decode(authorization).value_or(std::string{});
}

yaclib::Task<pg::LoginStatus> HeaderSecrets::Prove(pg::hba::Method method,
                                                   bool) {
  const auto credential = _credentials.LookupCredential(_user);
  const bool usable =
    credential && (method != pg::hba::Method::Scram || credential->scram);
  const auto verify = [&](const Credential& stored) {
    return VerifyCleartext(stored, _user, _password);
  };
  const bool matches = usable
                         ? verify(*credential)
                         : verify({.scram = _credentials.MockScram(_user)});
  const bool ok = usable && matches;
  co_return ok ? pg::LoginStatus::kOk : pg::LoginStatus::kFailed;
}

}  // namespace sdb::network::http
