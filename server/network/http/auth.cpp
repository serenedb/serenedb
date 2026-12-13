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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>

#include <utility>
#include <yaclib/coro/coro.hpp>

#include "utils/json_builder.h"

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

std::string_view BareBearerToken(std::string_view authorization) {
  if (!TakeScheme(authorization, "Bearer") ||
      absl::c_count(authorization, '.') != 2) {
    return {};
  }
  return authorization;
}

Refusal Refuse(const pg::hba::Rule* token_rule, const HttpRequest& request,
               bool https) {
  constexpr std::string_view kMetadata =
    "/.well-known/oauth-protected-resource";
  Refusal refusal{
    .body = R"({"error":"unauthorized"})",
    .headers = "WWW-Authenticate: Basic realm=\"serenedb\"\r\n",
  };
  if (!token_rule) {
    return refusal;
  }
  if (token_rule->method != pg::hba::Method::Oauth) {
    absl::StrAppend(&refusal.headers,
                    "WWW-Authenticate: Bearer realm=\"serenedb\"\r\n");
    return refusal;
  }
  const auto& oauth = token_rule->oauth;
  const auto path = request.target.substr(0, request.target.find('?'));
  const auto origin = absl::StrCat(https ? "https://" : "http://",
                                   request.Header(HttpHeader::Host));
  if (std::string_view resource = path;
      request.method == HttpMethod::Get &&
      absl::ConsumePrefix(&resource, kMetadata) &&
      (resource.empty() || resource.front() == '/')) {
    utils::JsonBuilder json;
    json.AppendRaw(R"({"resource":)");
    json.AppendQuoted(absl::StrCat(origin, resource));
    json.AppendRaw(R"(,"authorization_servers":[)");
    json.AppendQuoted(oauth.issuer);
    json.AppendRaw(R"(],"scopes_supported":[)");
    for (bool first = true; const std::string_view scope : absl::StrSplit(
                              oauth.scope, ' ', absl::SkipEmpty())) {
      if (!std::exchange(first, false)) {
        json.AppendRaw(',');
      }
      json.AppendQuoted(scope);
    }
    json.AppendRaw(R"(],"bearer_methods_supported":["header"]})");
    return {.status = HttpStatus::Ok, .body = std::string{json.View()}};
  }
  absl::StrAppend(&refusal.headers,
                  "WWW-Authenticate: Bearer realm=\"serenedb\", scope=\"",
                  oauth.scope, "\", resource_metadata=\"", origin, kMetadata,
                  path == "/" ? std::string_view{""} : path, "\"\r\n");
  return refusal;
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
